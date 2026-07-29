const http = require('http');
const dgram = require('dgram');
const xml2js = require('xml2js');
const uuid = require('node-uuid');
const url = require('url');
const fs = require('fs');
const logger = require('simple-node-logger');

const { getIp4FromMac } = require('./net-tools')
const OnvifEventClient = require('./onvif-event-client')
const { shouldRelayEvent } = require('./event-filters')

const sharedEventClients = new Map();

function getSharedEventClientKey(clientConfig) {
    return [
        clientConfig.hostname,
        clientConfig.port,
        clientConfig.path,
        clientConfig.username || '',
        clientConfig.password || '',
        clientConfig.https ? 'https' : 'http'
    ].join('|');
}

function getSharedEventClient(logger, name, clientConfig) {
    let key = getSharedEventClientKey(clientConfig);

    let entry = sharedEventClients.get(key);
    if (!entry) {
        let client = new OnvifEventClient(logger, name, clientConfig);
        entry = {
            client,
            started: false,
            consumers: new Map()
        };
        sharedEventClients.set(key, entry);
        logger.info(`EVENTS: ${name} - Created shared source relay client`);

        client.on('event', (evt) => {
            for (let consumer of entry.consumers.values()) {
                try {
                    consumer.onEvent(evt);
                } catch (err) {
                    if (consumer.onError)
                        consumer.onError(err);
                }
            }
        });

        client.on('status', (message) => {
            for (let consumer of entry.consumers.values()) {
                try {
                    consumer.onStatus(message);
                } catch (err) {
                    if (consumer.onError)
                        consumer.onError(err);
                }
            }
        });
    }
    return entry;
}

Date.prototype.stdTimezoneOffset = function () {
    let jan = new Date(this.getFullYear(), 0, 1);
    let jul = new Date(this.getFullYear(), 6, 1);
    return Math.max(jan.getTimezoneOffset(), jul.getTimezoneOffset());
}

Date.prototype.isDstObserved = function () {
    return this.getTimezoneOffset() < this.stdTimezoneOffset();
}

module.exports = class OnvifServer {
    constructor(logger, config) {
        this.config = config;
        this.logger = logger;

        this.config.hostname = getIp4FromMac(logger, this.config.mac);
        if (!this.config.hostname)
            return -1;

        this.videoSource = {
            attributes: {
                token: 'video_src_token'
            },
            Framerate: this.config.highQuality.framerate,
            Resolution: { Width: this.config.highQuality.width, Height: this.config.highQuality.height }
        };

        this.profiles = [
            {
                Name: 'MainStream',
                attributes: {
                    token: 'main_stream'
                },
                VideoSourceConfiguration: {
                    Name: 'VideoSource',
                    UseCount: 2,
                    attributes: {
                        token: 'video_src_config_token'
                    },
                    SourceToken: 'video_src_token',
                    Bounds: { attributes: { x: 0, y: 0, width: this.config.highQuality.width, height: this.config.highQuality.height } }
                },
                VideoEncoderConfiguration: {
                    attributes: {
                        token: 'encoder_hq_config_token'
                    },
                    Name: 'CardinalHqCameraConfiguration',
                    UseCount: 1,
                    Encoding: 'H264',
                    Resolution: {
                        Width: this.config.highQuality.width,
                        Height: this.config.highQuality.height
                    },
                    Quality: this.config.highQuality.quality,
                    RateControl: {
                        FrameRateLimit: this.config.highQuality.framerate,
                        EncodingInterval: 1,
                        BitrateLimit: this.config.highQuality.bitrate
                    },
                    H264: {
                        GovLength: this.config.highQuality.framerate,
                        H264Profile: 'Main'
                    },
                    SessionTimeout: 'PT1000S'
                }
            }
        ];

        if (this.config.lowQuality) {
            this.profiles.push(
                {
                    Name: 'SubStream',
                    attributes: {
                        token: 'sub_stream'
                    },
                    VideoSourceConfiguration: {
                        Name: 'VideoSource',
                        UseCount: 2,
                        attributes: {
                            token: 'video_src_config_token'
                        },
                        SourceToken: 'video_src_token',
                        Bounds: { attributes: { x: 0, y: 0, width: this.config.highQuality.width, height: this.config.highQuality.height } }
                    },
                    VideoEncoderConfiguration: {
                        attributes: {
                            token: 'encoder_lq_config_token'
                        },
                        Name: 'CardinalLqCameraConfiguration',
                        UseCount: 1,
                        Encoding: 'H264',
                        Resolution: {
                            Width: this.config.lowQuality.width,
                            Height: this.config.lowQuality.height
                        },
                        Quality: this.config.lowQuality.quality,
                        RateControl: {
                            FrameRateLimit: this.config.lowQuality.framerate,
                            EncodingInterval: 1,
                            BitrateLimit: this.config.lowQuality.bitrate
                        },
                        H264: {
                            GovLength: this.config.lowQuality.framerate,
                            H264Profile: 'Main'
                        },
                        SessionTimeout: 'PT1000S'
                    }
                }
            );
        }

        this.onvif = {
            DeviceService: {
                Device: {
                    GetSystemDateAndTime: (args) => {
                        let now = new Date();

                        let offset = now.getTimezoneOffset();
                        let abs_offset = Math.abs(offset);
                        let hrs_offset = Math.floor(abs_offset / 60);
                        let mins_offset = (abs_offset % 60);
                        let tz = 'UTC' + (offset < 0 ? '-' : '+') + hrs_offset + (mins_offset === 0 ? '' : ':' + mins_offset);

                        return {
                            SystemDateAndTime: {
                                DateTimeType: 'NTP',
                                DaylightSavings: now.isDstObserved(),
                                TimeZone: {
                                    TZ: tz
                                },
                                UTCDateTime: {
                                    Time: { Hour: now.getUTCHours(), Minute: now.getUTCMinutes(), Second: now.getUTCSeconds() },
                                    Date: { Year: now.getUTCFullYear(), Month: now.getUTCMonth() + 1, Day: now.getUTCDate() }
                                },
                                LocalDateTime: {
                                    Time: { Hour: now.getHours(), Minute: now.getMinutes(), Second: now.getSeconds() },
                                    Date: { Year: now.getFullYear(), Month: now.getMonth() + 1, Day: now.getDate() }
                                },
                                Extension: {}
                            }
                        };
                    },

                    GetCapabilities: (args) => {
                        let response = {
                            Capabilities: {}
                        };

                        if (args.Category === undefined || args.Category == 'All' || args.Category == 'Device') {
                            response.Capabilities['Device'] = {
                                XAddr: `http://${this.config.hostname}:${this.config.ports.server}/onvif/device_service`,
                                Network: {
                                    IPFilter: false,
                                    ZeroConfiguration: false,
                                    IPVersion6: false,
                                    DynDNS: false,
                                    Extension: {
                                        Dot11Configuration: false,
                                        Extension: {}
                                    }
                                },
                                System: {
                                    DiscoveryResolve: false,
                                    DiscoveryBye: false,
                                    RemoteDiscovery: false,
                                    SystemBackup: false,
                                    SystemLogging: false,
                                    FirmwareUpgrade: false,
                                    SupportedVersions: {
                                        Major: 2,
                                        Minor: 5
                                    },
                                    Extension: {
                                        HttpFirmwareUpgrade: false,
                                        HttpSystemBackup: false,
                                        HttpSystemLogging: false,
                                        HttpSupportInformation: false,
                                        Extension: {}
                                    }
                                },
                                IO: {
                                    InputConnectors: 0,
                                    RelayOutputs: 1,
                                    Extension: {
                                        Auxiliary: false,
                                        AuxiliaryCommands: '',
                                        Extension: {}
                                    }
                                },
                                Security: {
                                    'TLS1.1': false,
                                    'TLS1.2': false,
                                    OnboardKeyGeneration: false,
                                    AccessPolicyConfig: false,
                                    'X.509Token': false,
                                    SAMLToken: false,
                                    KerberosToken: false,
                                    RELToken: false,
                                    Extension: {
                                        'TLS1.0': false,
                                        Extension: {
                                            Dot1X: false,
                                            RemoteUserHandling: false
                                        }
                                    }
                                },
                                Extension: {}
                            };
                        }
                        if (args.Category === undefined || args.Category == 'All' || args.Category == 'Media') {
                            response.Capabilities['Media'] = {
                                XAddr: `http://${this.config.hostname}:${this.config.ports.server}/onvif/media_service`,
                                StreamingCapabilities: {
                                    RTPMulticast: false,
                                    RTP_TCP: true,
                                    RTP_RTSP_TCP: true,
                                    Extension: {}
                                },
                                Extension: {
                                    ProfileCapabilities: {
                                        MaximumNumberOfProfiles: this.profiles.length
                                    }
                                }
                            }
                        }

                        return response;
                    },

                    GetServices: (args) => {
                        return {
                            Service: [
                                {
                                    Namespace: 'http://www.onvif.org/ver10/device/wsdl',
                                    XAddr: `http://${this.config.hostname}:${this.config.ports.server}/onvif/device_service`,
                                    Version: {
                                        Major: 2,
                                        Minor: 5,
                                    }
                                },
                                {
                                    Namespace: 'http://www.onvif.org/ver10/media/wsdl',
                                    XAddr: `http://${this.config.hostname}:${this.config.ports.server}/onvif/media_service`,
                                    Version: {
                                        Major: 2,
                                        Minor: 5,
                                    }
                                }
                            ]
                        };
                    },

                    GetDeviceInformation: (args) => {
                        return {
                            Manufacturer: 'rtsp-2-onvif',
                            Model: `${this.config.name}`,
                            FirmwareVersion: '1.0.0',
                            SerialNumber: `${this.config.name.replace(' ', '_')}-0000`,
                            HardwareId: `${this.config.name.replace(' ', '_')}-1001`
                        };
                    }

                }
            },

            MediaService: {
                Media: {
                    GetProfiles: (args) => {
                        return {
                            Profiles: this.profiles
                        };
                    },

                    GetVideoSources: (args) => {
                        return {
                            VideoSources: [
                                this.videoSource
                            ]
                        };
                    },

                    GetSnapshotUri: (args) => {
                        let uri = `http://${this.config.hostname}:${this.config.ports.server}/snapshot.png`;
                        if (args.ProfileToken == 'sub_stream' && this.config.lowQuality && this.config.lowQuality.snapshot)
                            uri = `http://${this.config.hostname}:${this.config.ports.snapshot}${this.config.lowQuality.snapshot}`;
                        else if (this.config.highQuality.snapshot)
                            uri = `http://${this.config.hostname}:${this.config.ports.snapshot}${this.config.highQuality.snapshot}`;

                        return {
                            MediaUri: {
                                Uri: uri,
                                InvalidAfterConnect: false,
                                InvalidAfterReboot: false,
                                Timeout: 'PT30S'
                            }
                        };
                    },

                    GetStreamUri: (args) => {
                        let path = this.config.highQuality.rtsp;
                        if (args.ProfileToken == 'sub_stream' && this.config.lowQuality)
                            path = this.config.lowQuality.rtsp;

                        return {
                            MediaUri: {
                                Uri: `rtsp://${this.config.hostname}:${this.config.ports.rtsp}${path}`,
                                InvalidAfterConnect: false,
                                InvalidAfterReboot: false,
                                Timeout: 'PT30S'
                            }
                        };
                    }
                }
            }
        };

        this.setupEventsRelay();
    }

    setupEventsRelay() {
        let eventConfig = this.config.events || {};
        this.eventsEnabled = eventConfig.enabled !== false;
        if (!this.eventsEnabled)
            return;

        this.eventTopics = new Set();
        this.eventBuffer = [];
        this.eventBufferMaxSize = 200;
        this.eventSeq = 0;
        this.pullPointSubscriptions = new Map();
        this.pullPointFallbacks = new Map();

        let clientConfig = {
            hostname: this.config.target.hostname,
            port: this.config.events.port || 80,
            path: this.config.events.path || '/onvif/device_service',
            username: this.config.events.username,
            password: this.config.events.password,
            https: this.config.events.https,
            retrySeconds: this.config.events.retrySeconds
        };

        this.eventClientEntry = getSharedEventClient(this.logger, this.config.name, clientConfig);
        this.eventClient = this.eventClientEntry.client;

        // Keep the consumer id unique per virtual camera instance even if
        // users duplicate a config block (including uuid) by mistake.
        this.eventConsumerId = [
            this.config.uuid || 'nouuid',
            this.config.name || 'noname',
            this.config.hostname || 'nohost',
            this.config.ports && this.config.ports.server || 'noport'
        ].join('|');
        this.eventClientEntry.consumers.set(this.eventConsumerId, {
            onEvent: (evt) => this.onSourceEvent(evt),
            onStatus: (message) => this.logger.info(`EVENTS: ${this.config.name} - ${message}`),
            onError: (err) => this.logger.error(`EVENTS: ${this.config.name} - Relay consumer error: ${err.message}`)
        });
        this.logger.info(`EVENTS: ${this.config.name} - Shared source relay consumers: ${this.eventClientEntry.consumers.size}`);

        this.subscriptionCleanupInterval = setInterval(() => this.pruneExpiredSubscriptions(), 60 * 1000);
    }

    startEventsRelay() {
        if (!this.eventsEnabled)
            return;

        this.logger.info(`EVENTS: ${this.config.name} - Relaying ONVIF events from ${this.config.target.hostname}:${this.config.events.port || 80}`);
        if (!this.eventClientEntry.started) {
            this.eventClientEntry.started = true;
            this.eventClient.start();
        }
    }

    onSourceEvent(evt) {
        if (!evt)
            return;

        // Clone incoming event so one virtual camera's normalization/filtering
        // cannot mutate data observed by other proxies sharing the same source.
        let normalizedEvent = {
            ...evt,
            topic: this.normalizeTopic(evt.topic),
            source: Array.isArray(evt.source) ? evt.source.map((item) => ({ ...item })) : [],
            data: Array.isArray(evt.data) ? evt.data.map((item) => ({ ...item })) : []
        };

        if (process.env.DEBUG) {
            this.logger.debug(`EVENTS: ${this.config.name} - Source event ${normalizedEvent.topic} source=${JSON.stringify(normalizedEvent.source)} data=${JSON.stringify(normalizedEvent.data)}`);
        }

        if (!shouldRelayEvent(normalizedEvent, this.config)) {
            if (process.env.DEBUG)
                this.logger.debug(`EVENTS: ${this.config.name} - Filtered out ${normalizedEvent.topic} source=${JSON.stringify(normalizedEvent.source)} data=${JSON.stringify(normalizedEvent.data)}`);
            return;
        }

        this.eventTopics.add(normalizedEvent.topic);

        this.eventSeq++;
        this.eventBuffer.push({ id: this.eventSeq, ...normalizedEvent });
        if (this.eventBuffer.length > this.eventBufferMaxSize)
            this.eventBuffer.shift();

        if (process.env.DEBUG)
            this.logger.debug(`EVENTS: ${this.config.name} - ${normalizedEvent.topic} ${JSON.stringify(normalizedEvent.data)}`);

        // Wake up any PullMessages calls that are long-polling for new events.
        for (let sub of this.pullPointSubscriptions.values()) {
            if (sub.waiter)
                sub.waiter();
        }
    }

    // Some camera/NVR ONVIF implementations send topics that don't match the
    // canonical ONVIF topic string (missing namespace prefix, or in Dahua's
    // case, an outright typo: "CellMotionDetectro" instead of
    // "CellMotionDetector"). Clients that match on the exact canonical topic
    // (which is most of them) would silently never see that event otherwise,
    // so known-bad topics get corrected here. Add to KNOWN_TOPIC_FIXES or
    // config.events.topicFixes (raw -> canonical) if you hit others.
    normalizeTopic(rawTopic) {
        let topic = (rawTopic || '').trim();

        let customFixes = (this.config.events && this.config.events.topicFixes) || {};
        if (customFixes[topic])
            return customFixes[topic];

        const KNOWN_TOPIC_FIXES = {
            'tns1:RuleEngine/CellMotionDetectro/Motion': 'tns1:RuleEngine/CellMotionDetector/Motion',
            'RuleEngine/CellMotionDetectro/Motion': 'tns1:RuleEngine/CellMotionDetector/Motion'
        };
        if (KNOWN_TOPIC_FIXES[topic])
            return KNOWN_TOPIC_FIXES[topic];

        // Normalize a missing/unexpected namespace prefix to tns1:, which is
        // what the ONVIF topic set (and most clients) expect.
        if (!topic.startsWith('tns1:')) {
            topic = /^[A-Za-z0-9]+:/.test(topic)
                ? topic.replace(/^[A-Za-z0-9]+:/, 'tns1:')
                : 'tns1:' + topic;
        }

        return topic;
    }

    pruneExpiredSubscriptions() {
        let now = Date.now();
        for (let [id, sub] of this.pullPointSubscriptions.entries()) {
            if (sub.expires < now)
                this.pullPointSubscriptions.delete(id);
        }
    }

    xmlEscape(value) {
        return String(value)
            .replace(/&/g, '&amp;')
            .replace(/</g, '&lt;')
            .replace(/>/g, '&gt;')
            .replace(/"/g, '&quot;')
            .replace(/'/g, '&apos;');
    }

    getRequestAction(body) {
        let bodyMatch = body.match(/<(?:\w+:)?Body\b[^>]*>([\s\S]*?)<\/(?:\w+:)?Body>/);
        if (!bodyMatch)
            return null;

        let actionMatch = bodyMatch[1].match(/<(?:(?:\w+):)?([A-Za-z0-9_]+)\b/);
        return actionMatch ? actionMatch[1] : null;
    }

    getRequestValue(body, name) {
        let match = body.match(new RegExp(`<(?:\\w+:)?${name}\\b[^>]*>([\\s\\S]*?)</(?:\\w+:)?${name}>`));
        return match ? match[1].trim() : undefined;
    }

    extractSubscriptionId(body, requestUrl) {
        let parsedUrl = url.parse(requestUrl || '', true);
        let queryId = parsedUrl.query && (parsedUrl.query.Sub || parsedUrl.query.sub || parsedUrl.query.subscriptionId || parsedUrl.query.SubscriptionId);
        if (queryId)
            return String(queryId);

        let subMatch = (body || '').match(/<(?:\w+:)?Address[^>]*>([\s\S]*?)<\/(?:\w+:)?Address>/i);
        if (subMatch) {
            let address = subMatch[1].trim();
            let match = address.match(/[?&](?:Sub|sub)=(.+?)(?:&|$)/);
            if (match)
                return decodeURIComponent(match[1]);
        }

        return undefined;
    }

    readRequestBody(request, callback) {
        let chunks = [];
        request.on('data', (chunk) => chunks.push(chunk));
        request.on('end', () => callback(Buffer.concat(chunks).toString('utf8')));
    }

    soapEnvelope(content) {
        return `<?xml version="1.0" encoding="UTF-8"?>
<s:Envelope xmlns:s="http://www.w3.org/2003/05/soap-envelope" xmlns:tds="http://www.onvif.org/ver10/device/wsdl" xmlns:trt="http://www.onvif.org/ver10/media/wsdl" xmlns:tt="http://www.onvif.org/ver10/schema" xmlns:tev="http://www.onvif.org/ver10/events/wsdl" xmlns:wsnt="http://docs.oasis-open.org/wsn/b-2" xmlns:wsa="http://www.w3.org/2005/08/addressing" xmlns:wstop="http://docs.oasis-open.org/wsn/t-1" xmlns:tns1="http://www.onvif.org/ver10/topics">
  <s:Body>
${content}
  </s:Body>
</s:Envelope>`;
    }

    sendSoapResponse(response, content) {
        let xml = this.soapEnvelope(content);
        response.writeHead(200, {
            'Content-Type': 'application/soap+xml; charset=utf-8',
            'Content-Length': Buffer.byteLength(xml)
        });
        response.end(xml);
    }

    sendSoapFault(response, reason) {
        this.logger.error(`SERVER: ${reason}`);
        this.sendSoapResponse(response, `    <s:Fault>
      <s:Code><s:Value>s:Sender</s:Value></s:Code>
      <s:Reason><s:Text xml:lang="en">${this.xmlEscape(reason)}</s:Text></s:Reason>
    </s:Fault>`);
    }

    getTimezone() {
        let now = new Date();
        let offset = now.getTimezoneOffset();
        let absOffset = Math.abs(offset);
        let hours = Math.floor(absOffset / 60);
        let minutes = absOffset % 60;
        return 'UTC' + (offset > 0 ? '-' : '+') + hours + (minutes === 0 ? '' : ':' + minutes);
    }

    getSystemDateAndTimeResponse() {
        let now = new Date();
        return `    <tds:GetSystemDateAndTimeResponse>
      <tds:SystemDateAndTime>
        <tt:DateTimeType>NTP</tt:DateTimeType>
        <tt:DaylightSavings>${now.isDstObserved()}</tt:DaylightSavings>
        <tt:TimeZone><tt:TZ>${this.getTimezone()}</tt:TZ></tt:TimeZone>
        <tt:UTCDateTime>
          <tt:Time><tt:Hour>${now.getUTCHours()}</tt:Hour><tt:Minute>${now.getUTCMinutes()}</tt:Minute><tt:Second>${now.getUTCSeconds()}</tt:Second></tt:Time>
          <tt:Date><tt:Year>${now.getUTCFullYear()}</tt:Year><tt:Month>${now.getUTCMonth() + 1}</tt:Month><tt:Day>${now.getUTCDate()}</tt:Day></tt:Date>
        </tt:UTCDateTime>
        <tt:LocalDateTime>
          <tt:Time><tt:Hour>${now.getHours()}</tt:Hour><tt:Minute>${now.getMinutes()}</tt:Minute><tt:Second>${now.getSeconds()}</tt:Second></tt:Time>
          <tt:Date><tt:Year>${now.getFullYear()}</tt:Year><tt:Month>${now.getMonth() + 1}</tt:Month><tt:Day>${now.getDate()}</tt:Day></tt:Date>
        </tt:LocalDateTime>
      </tds:SystemDateAndTime>
    </tds:GetSystemDateAndTimeResponse>`;
    }

    getServicesResponse() {
        return `    <tds:GetServicesResponse>
      <tds:Service>
        <tds:Namespace>http://www.onvif.org/ver10/device/wsdl</tds:Namespace>
        <tds:XAddr>http://${this.config.hostname}:${this.config.ports.server}/onvif/device_service</tds:XAddr>
        <tds:Version><tt:Major>2</tt:Major><tt:Minor>5</tt:Minor></tds:Version>
      </tds:Service>
      <tds:Service>
        <tds:Namespace>http://www.onvif.org/ver10/media/wsdl</tds:Namespace>
        <tds:XAddr>http://${this.config.hostname}:${this.config.ports.server}/onvif/media_service</tds:XAddr>
        <tds:Version><tt:Major>2</tt:Major><tt:Minor>5</tt:Minor></tds:Version>
      </tds:Service>${this.eventsEnabled ? `
      <tds:Service>
        <tds:Namespace>http://www.onvif.org/ver10/events/wsdl</tds:Namespace>
        <tds:XAddr>http://${this.config.hostname}:${this.config.ports.server}/onvif/events_service</tds:XAddr>
        <tds:Version><tt:Major>2</tt:Major><tt:Minor>5</tt:Minor></tds:Version>
      </tds:Service>` : ''}
    </tds:GetServicesResponse>`;
    }

    getCapabilitiesResponse() {
        return `    <tds:GetCapabilitiesResponse>
      <tds:Capabilities>
        <tt:Device>
          <tt:XAddr>http://${this.config.hostname}:${this.config.ports.server}/onvif/device_service</tt:XAddr>
          <tt:Network><tt:IPFilter>false</tt:IPFilter><tt:ZeroConfiguration>false</tt:ZeroConfiguration><tt:IPVersion6>false</tt:IPVersion6><tt:DynDNS>false</tt:DynDNS></tt:Network>
          <tt:System>
            <tt:DiscoveryResolve>false</tt:DiscoveryResolve>
            <tt:DiscoveryBye>false</tt:DiscoveryBye>
            <tt:RemoteDiscovery>false</tt:RemoteDiscovery>
            <tt:SystemBackup>false</tt:SystemBackup>
            <tt:SystemLogging>false</tt:SystemLogging>
            <tt:FirmwareUpgrade>false</tt:FirmwareUpgrade>
            <tt:SupportedVersions><tt:Major>2</tt:Major><tt:Minor>5</tt:Minor></tt:SupportedVersions>
          </tt:System>
          <tt:IO><tt:InputConnectors>0</tt:InputConnectors><tt:RelayOutputs>0</tt:RelayOutputs></tt:IO>
          <tt:Security><tt:TLS1.1>false</tt:TLS1.1><tt:TLS1.2>false</tt:TLS1.2><tt:OnboardKeyGeneration>false</tt:OnboardKeyGeneration><tt:AccessPolicyConfig>false</tt:AccessPolicyConfig><tt:X.509Token>false</tt:X.509Token><tt:SAMLToken>false</tt:SAMLToken><tt:KerberosToken>false</tt:KerberosToken><tt:RELToken>false</tt:RELToken></tt:Security>
        </tt:Device>
        <tt:Media>
          <tt:XAddr>http://${this.config.hostname}:${this.config.ports.server}/onvif/media_service</tt:XAddr>
          <tt:StreamingCapabilities><tt:RTPMulticast>false</tt:RTPMulticast><tt:RTP_TCP>true</tt:RTP_TCP><tt:RTP_RTSP_TCP>true</tt:RTP_RTSP_TCP></tt:StreamingCapabilities>
        </tt:Media>${this.eventsEnabled ? `
        <tt:Events>
          <tt:XAddr>http://${this.config.hostname}:${this.config.ports.server}/onvif/events_service</tt:XAddr>
          <tt:WSSubscriptionPolicySupport>false</tt:WSSubscriptionPolicySupport>
          <tt:WSPullPointSupport>true</tt:WSPullPointSupport>
          <tt:WSPausableSubscriptionManagerInterfaceSupport>false</tt:WSPausableSubscriptionManagerInterfaceSupport>
        </tt:Events>` : ''}
      </tds:Capabilities>
    </tds:GetCapabilitiesResponse>`;
    }

    getDeviceInformationResponse() {
        let safeName = this.xmlEscape(this.config.name);
        let serialName = this.xmlEscape(this.config.name.replace(' ', '_'));
        return `    <tds:GetDeviceInformationResponse>
      <tds:Manufacturer>rtsp-to-onvif</tds:Manufacturer>
      <tds:Model>${safeName}</tds:Model>
      <tds:FirmwareVersion>1.0.0</tds:FirmwareVersion>
      <tds:SerialNumber>${serialName}-0000</tds:SerialNumber>
      <tds:HardwareId>${serialName}-1001</tds:HardwareId>
    </tds:GetDeviceInformationResponse>`;
    }

    profileXml(profile, wrapperTag = 'trt:Profiles') {
        let token = this.xmlEscape(profile.attributes.token);
        let encoder = profile.VideoEncoderConfiguration;
        return `      <${wrapperTag} token="${token}" fixed="true">
        <tt:Name>${this.xmlEscape(profile.Name)}</tt:Name>
        <tt:VideoSourceConfiguration token="${this.xmlEscape(profile.VideoSourceConfiguration.attributes.token)}">
          <tt:Name>${this.xmlEscape(profile.VideoSourceConfiguration.Name)}</tt:Name>
          <tt:UseCount>${profile.VideoSourceConfiguration.UseCount}</tt:UseCount>
          <tt:SourceToken>${this.xmlEscape(profile.VideoSourceConfiguration.SourceToken)}</tt:SourceToken>
          <tt:Bounds x="0" y="0" width="${profile.VideoSourceConfiguration.Bounds.attributes.width}" height="${profile.VideoSourceConfiguration.Bounds.attributes.height}"/>
        </tt:VideoSourceConfiguration>
        <tt:VideoEncoderConfiguration token="${this.xmlEscape(encoder.attributes.token)}">
          <tt:Name>${this.xmlEscape(encoder.Name)}</tt:Name>
          <tt:UseCount>${encoder.UseCount}</tt:UseCount>
          <tt:Encoding>${encoder.Encoding}</tt:Encoding>
          <tt:Resolution><tt:Width>${encoder.Resolution.Width}</tt:Width><tt:Height>${encoder.Resolution.Height}</tt:Height></tt:Resolution>
          <tt:Quality>${encoder.Quality}</tt:Quality>
          <tt:RateControl><tt:FrameRateLimit>${encoder.RateControl.FrameRateLimit}</tt:FrameRateLimit><tt:EncodingInterval>${encoder.RateControl.EncodingInterval}</tt:EncodingInterval><tt:BitrateLimit>${encoder.RateControl.BitrateLimit}</tt:BitrateLimit></tt:RateControl>
          <tt:H264><tt:GovLength>${encoder.H264.GovLength}</tt:GovLength><tt:H264Profile>${encoder.H264.H264Profile}</tt:H264Profile></tt:H264>
          <tt:SessionTimeout>${encoder.SessionTimeout}</tt:SessionTimeout>
        </tt:VideoEncoderConfiguration>
      </${wrapperTag}>`;
    }

    getProfilesResponse() {
        return `    <trt:GetProfilesResponse>
${this.profiles.map((profile) => this.profileXml(profile)).join('\n')}
    </trt:GetProfilesResponse>`;
    }

    getProfileResponse(profileToken) {
        let profile = this.profiles.find((candidate) => candidate.attributes.token === profileToken)
            || this.profiles[0];

        if (!profile)
            return `    <trt:GetProfileResponse/>
`;

        return `    <trt:GetProfileResponse>
${this.profileXml(profile, 'trt:Profile')}
    </trt:GetProfileResponse>`;
    }

    getVideoSourcesResponse() {
        return `    <trt:GetVideoSourcesResponse>
      <trt:VideoSources token="${this.xmlEscape(this.videoSource.attributes.token)}">
        <tt:Framerate>${this.videoSource.Framerate}</tt:Framerate>
        <tt:Resolution><tt:Width>${this.videoSource.Resolution.Width}</tt:Width><tt:Height>${this.videoSource.Resolution.Height}</tt:Height></tt:Resolution>
      </trt:VideoSources>
    </trt:GetVideoSourcesResponse>`;
    }

    getSnapshotUri(profileToken) {
        if (profileToken == 'sub_stream' && this.config.lowQuality && this.config.lowQuality.snapshot)
            return `http://${this.config.hostname}:${this.config.ports.snapshot}${this.config.lowQuality.snapshot}`;
        if (this.config.highQuality.snapshot)
            return `http://${this.config.hostname}:${this.config.ports.snapshot}${this.config.highQuality.snapshot}`;
        return `http://${this.config.hostname}:${this.config.ports.server}/snapshot.png`;
    }

    getSnapshotUriResponse(profileToken) {
        return `    <trt:GetSnapshotUriResponse>
      <trt:MediaUri>
        <tt:Uri>${this.xmlEscape(this.getSnapshotUri(profileToken))}</tt:Uri>
        <tt:InvalidAfterConnect>false</tt:InvalidAfterConnect>
        <tt:InvalidAfterReboot>false</tt:InvalidAfterReboot>
        <tt:Timeout>PT30S</tt:Timeout>
      </trt:MediaUri>
    </trt:GetSnapshotUriResponse>`;
    }

    getStreamUri(profileToken) {
        let path = this.config.highQuality.rtsp;
        if (profileToken == 'sub_stream' && this.config.lowQuality)
            path = this.config.lowQuality.rtsp;
        return `rtsp://${this.config.hostname}:${this.config.ports.rtsp}${path}`;
    }

    getStreamUriResponse(profileToken) {
        return `    <trt:GetStreamUriResponse>
      <trt:MediaUri>
        <tt:Uri>${this.xmlEscape(this.getStreamUri(profileToken))}</tt:Uri>
        <tt:InvalidAfterConnect>false</tt:InvalidAfterConnect>
        <tt:InvalidAfterReboot>false</tt:InvalidAfterReboot>
        <tt:Timeout>PT30S</tt:Timeout>
      </trt:MediaUri>
    </trt:GetStreamUriResponse>`;
    }

    // ---- Events (PullPoint relay) ----

    getEventPropertiesResponse() {
        let topics = this.eventTopics && this.eventTopics.size
            ? Array.from(this.eventTopics)
            : ['tns1:VideoSource/MotionAlarm', 'tns1:RuleEngine/CellMotionDetector/Motion'];

        let topicXml = topics.map((topic) => {
            let parts = topic.replace(/^tns1:/, '').split('/').filter(Boolean);
            return this.buildTopicNode(parts);
        }).join('\n');

        return `    <tev:GetEventPropertiesResponse>
      <wsnt:TopicNamespaceLocation>http://www.onvif.org/onvif/ver10/topics/topicns.xml</wsnt:TopicNamespaceLocation>
      <wstop:TopicSet>
${topicXml}
      </wstop:TopicSet>
      <tev:TopicExpressionDialect>http://docs.oasis-open.org/wsn/t-1/TopicExpression/Concrete</tev:TopicExpressionDialect>
      <wsnt:MessageContentFilterDialect>http://www.onvif.org/ver10/tev/messageContentFilter/ItemFilter</wsnt:MessageContentFilterDialect>
    </tev:GetEventPropertiesResponse>`;
    }

    buildTopicNode(parts) {
        if (parts.length === 0)
            return '';
        let [head, ...rest] = parts;
        if (rest.length === 0)
            return `        <tns1:${this.xmlEscape(head)}/>`;
        return `        <tns1:${this.xmlEscape(head)}>\n${this.buildTopicNode(rest)}\n        </tns1:${this.xmlEscape(head)}>`;
    }

    createPullPointSubscriptionResponse() {
        let subId = uuid.v4();
        let now = new Date();
        let ttlSeconds = 600;
        let expires = new Date(now.getTime() + ttlSeconds * 1000);

        this.pullPointSubscriptions.set(subId, {
            created: now.getTime(),
            expires: expires.getTime(),
            cursor: this.eventSeq, // only deliver events that arrive after this subscription starts
            waiter: null
        });

        let address = `http://${this.config.hostname}:${this.config.ports.server}/onvif/events_service?Sub=${subId}`;
    // Clients may call back with an absolute address, relative path, or
    // bare endpoint path. Track common forms so PullMessages can resolve
    // the correct subscription even when Sub is omitted.
    this.pullPointFallbacks.set(address, subId);
    this.pullPointFallbacks.set(`/onvif/events_service?Sub=${subId}`, subId);
    this.pullPointFallbacks.set('/onvif/events_service', subId);

        return `    <tev:CreatePullPointSubscriptionResponse>
      <tev:SubscriptionReference>
        <wsa:Address>${this.xmlEscape(address)}</wsa:Address>
      </tev:SubscriptionReference>
      <wsnt:CurrentTime>${now.toISOString()}</wsnt:CurrentTime>
      <wsnt:TerminationTime>${expires.toISOString()}</wsnt:TerminationTime>
    </tev:CreatePullPointSubscriptionResponse>`;
    }

    resolveSubscription(subId) {
        let normalizedSubId = typeof subId === 'string' ? subId.trim() : '';
        if (normalizedSubId && this.pullPointSubscriptions.has(normalizedSubId))
            return { id: normalizedSubId, sub: this.pullPointSubscriptions.get(normalizedSubId) };

        let now = Date.now();
        let newestId = null;
        let newest = null;
        for (let [id, sub] of this.pullPointSubscriptions.entries()) {
            if (sub.expires <= now)
                continue;
            if (!newest || sub.created > newest.created) {
                newestId = id;
                newest = sub;
            }
        }
        return newestId ? { id: newestId, sub: newest } : null;
    }

    resolveSubscriptionByUrl(requestUrl) {
        if (!requestUrl)
            return null;

        let parsedUrl = url.parse(requestUrl, true);
        let candidate = parsedUrl.query && (parsedUrl.query.Sub || parsedUrl.query.sub || parsedUrl.query.subscriptionId || parsedUrl.query.SubscriptionId);
        if (candidate && this.pullPointSubscriptions.has(String(candidate)))
            return { id: String(candidate), sub: this.pullPointSubscriptions.get(String(candidate)) };

        let fallbackId = this.pullPointFallbacks.get(requestUrl);
        if (fallbackId && this.pullPointSubscriptions.has(fallbackId))
            return { id: fallbackId, sub: this.pullPointSubscriptions.get(fallbackId) };

        // Normalize absolute/relative URL forms and retry fallback lookup.
        try {
            let parsed = requestUrl.startsWith('http://') || requestUrl.startsWith('https://')
                ? url.parse(requestUrl, true)
                : url.parse(`http://placeholder${requestUrl}`, true);
            let normalizedWithSub = parsed.query && (parsed.query.Sub || parsed.query.sub)
                ? `${parsed.pathname}?Sub=${parsed.query.Sub || parsed.query.sub}`
                : parsed.pathname;

            let normalizedFallbackId = this.pullPointFallbacks.get(normalizedWithSub)
                || this.pullPointFallbacks.get(parsed.pathname);
            if (normalizedFallbackId && this.pullPointSubscriptions.has(normalizedFallbackId)) {
                return { id: normalizedFallbackId, sub: this.pullPointSubscriptions.get(normalizedFallbackId) };
            }
        } catch (err) {
            // Ignore malformed request URLs and continue with active fallback.
        }

        let activeSubscriptions = Array.from(this.pullPointSubscriptions.entries())
            .filter(([, sub]) => sub.expires > Date.now())
            .sort((a, b) => b[1].created - a[1].created);
        if (activeSubscriptions.length >= 1)
            return { id: activeSubscriptions[0][0], sub: activeSubscriptions[0][1] };

        return null;
    }

    notificationXml(evt) {
        let sourceItems = (evt.source || []).map((item) =>
            `            <tt:SimpleItem Name="${this.xmlEscape(item.name)}" Value="${this.xmlEscape(item.value)}"/>`).join('\n');
        let dataItems = (evt.data || []).map((item) =>
            `            <tt:SimpleItem Name="${this.xmlEscape(item.name)}" Value="${this.xmlEscape(item.value)}"/>`).join('\n');

        return `      <wsnt:NotificationMessage>
        <wsnt:Topic Dialect="http://www.onvif.org/ver10/tev/topicExpression/ConcreteSet">${this.xmlEscape(evt.topic)}</wsnt:Topic>
        <wsnt:Message>
          <tt:Message UtcTime="${this.xmlEscape(evt.utcTime)}" PropertyOperation="${this.xmlEscape(evt.propertyOperation || 'Changed')}">
            ${sourceItems ? `<tt:Source>\n${sourceItems}\n            </tt:Source>` : '<tt:Source/>'}
            ${dataItems ? `<tt:Data>\n${dataItems}\n            </tt:Data>` : '<tt:Data/>'}
          </tt:Message>
        </wsnt:Message>
      </wsnt:NotificationMessage>`;
    }

    handlePullMessages(body, response, subId, requestUrl) {
        let resolved = this.resolveSubscription(subId) || this.resolveSubscriptionByUrl(requestUrl);
        if (!resolved)
            return this.sendSoapFault(response, 'Unknown or expired PullPoint subscription');

        let { sub } = resolved;
        let requestedTimeout = this.parseIsoDurationSeconds(this.getRequestValue(body, 'Timeout')) || 20;
        let messageLimit = parseInt(this.getRequestValue(body, 'MessageLimit'), 10) || 50;
        let waitSeconds = Math.min(Math.max(requestedTimeout, 1), 60);

        let respondNow = () => {
            let pending = this.eventBuffer.filter((evt) => evt.id > sub.cursor).slice(0, messageLimit);
            if (pending.length > 0)
                sub.cursor = pending[pending.length - 1].id;

            let now = new Date();
            let terminationTime = new Date(sub.expires);
            let messagesXml = pending.map((evt) => this.notificationXml(evt)).join('\n');

            this.sendSoapResponse(response, `    <tev:PullMessagesResponse>
      <wsnt:CurrentTime>${now.toISOString()}</wsnt:CurrentTime>
      <wsnt:TerminationTime>${terminationTime.toISOString()}</wsnt:TerminationTime>
${messagesXml}
    </tev:PullMessagesResponse>`);
        };

        let hasPending = this.eventBuffer.some((evt) => evt.id > sub.cursor);
        if (hasPending || !this.eventsEnabled) {
            return respondNow();
        }

        // Long-poll: wait for either a new event or the requested timeout.
        let timer = setTimeout(() => {
            sub.waiter = null;
            respondNow();
        }, waitSeconds * 1000);

        sub.waiter = () => {
            clearTimeout(timer);
            sub.waiter = null;
            respondNow();
        };
    }

    parseIsoDurationSeconds(duration) {
        if (!duration)
            return null;
        let match = duration.match(/^PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?$/);
        if (!match)
            return null;
        let hours = parseInt(match[1] || 0, 10);
        let minutes = parseInt(match[2] || 0, 10);
        let seconds = parseFloat(match[3] || 0);
        return hours * 3600 + minutes * 60 + seconds;
    }

    renewResponse(body, subId, requestUrl) {
        let resolved = this.resolveSubscription(subId) || this.resolveSubscriptionByUrl(requestUrl);
        let ttlSeconds = this.parseIsoDurationSeconds(this.getRequestValue(body, 'TerminationTime')) || 600;
        let now = new Date();
        let expires = new Date(now.getTime() + ttlSeconds * 1000);

        if (resolved)
            resolved.sub.expires = expires.getTime();

        return `    <wsnt:RenewResponse>
      <wsnt:CurrentTime>${now.toISOString()}</wsnt:CurrentTime>
      <wsnt:TerminationTime>${expires.toISOString()}</wsnt:TerminationTime>
    </wsnt:RenewResponse>`;
    }

    unsubscribeResponse(subId, requestUrl) {
        let resolved = this.resolveSubscription(subId) || this.resolveSubscriptionByUrl(requestUrl);
        if (resolved)
            this.pullPointSubscriptions.delete(resolved.id);
        return `    <wsnt:UnsubscribeResponse/>`;
    }

    handleOnvifRequest(request, response, subId) {
        this.readRequestBody(request, (body) => {
            let action = this.getRequestAction(body);
            let profileToken = this.getRequestValue(body, 'ProfileToken');
            let resolvedSubId = this.extractSubscriptionId(body, request.url) || subId;

            if (process.env.DEBUG) {
                let pathname = url.parse(request.url, true).pathname;
                let bodyPreview = (body || '').replace(/\s+/g, ' ').trim();
                this.logger.debug(`SERVER: ${this.config.name} - Handling POST on ${pathname}`);
                this.logger.debug(`SERVER: ${this.config.name} - Action ${action || '(none)'}`);
                this.logger.debug(`SERVER: ${this.config.name} - SOAP body: ${bodyPreview || '(empty)'}`);
            }

            switch (action) {
                case 'GetSystemDateAndTime':
                    return this.sendSoapResponse(response, this.getSystemDateAndTimeResponse());
                case 'GetServices':
                    return this.sendSoapResponse(response, this.getServicesResponse());
                case 'GetCapabilities':
                    return this.sendSoapResponse(response, this.getCapabilitiesResponse());
                case 'GetDeviceInformation':
                    return this.sendSoapResponse(response, this.getDeviceInformationResponse());
                case 'GetProfiles':
                    return this.sendSoapResponse(response, this.getProfilesResponse());
                case 'GetProfile':
                    return this.sendSoapResponse(response, this.getProfileResponse(profileToken));
                case 'GetVideoSources':
                    return this.sendSoapResponse(response, this.getVideoSourcesResponse());
                case 'GetSnapshotUri':
                    return this.sendSoapResponse(response, this.getSnapshotUriResponse(profileToken));
                case 'GetStreamUri':
                    return this.sendSoapResponse(response, this.getStreamUriResponse(profileToken));
                case 'GetEventProperties':
                    if (!this.eventsEnabled)
                        return this.sendSoapFault(response, 'Events service is not enabled');
                    return this.sendSoapResponse(response, this.getEventPropertiesResponse());
                case 'CreatePullPointSubscription':
                    if (!this.eventsEnabled)
                        return this.sendSoapFault(response, 'Events service is not enabled');
                    return this.sendSoapResponse(response, this.createPullPointSubscriptionResponse());
                case 'PullMessages':
                    if (!this.eventsEnabled)
                        return this.sendSoapFault(response, 'Events service is not enabled');
                    return this.handlePullMessages(body, response, resolvedSubId, request.url);
                case 'Renew':
                    if (!this.eventsEnabled)
                        return this.sendSoapFault(response, 'Events service is not enabled');
                    return this.sendSoapResponse(response, this.renewResponse(body, resolvedSubId, request.url));
                case 'Unsubscribe':
                    if (!this.eventsEnabled)
                        return this.sendSoapFault(response, 'Events service is not enabled');
                    return this.sendSoapResponse(response, this.unsubscribeResponse(resolvedSubId, request.url));
                default:
                    return this.sendSoapFault(response, `Unsupported ONVIF action ${action || '(none)'}`);
            }
        });
    }

    listen(request, response) {
        let parsedUrl = url.parse(request.url, true);
        let action = parsedUrl.pathname;
        if ((action == '/onvif/device_service' || action == '/onvif/media_service') && request.method == 'POST') {
            this.handleOnvifRequest(request, response);
        } else if (action == '/onvif/events_service' && request.method == 'POST') {
            this.handleOnvifRequest(request, response, parsedUrl.query.Sub);
        } else if (action == '/onvif/device_service' && request.method == 'GET') {
            let xml = fs.readFileSync('./wsdl/device_service.wsdl', 'utf8');
            response.writeHead(200, { 'Content-Type': 'text/xml; charset=utf-8' });
            response.end(xml);
        } else if (action == '/onvif/media_service' && request.method == 'GET') {
            let xml = fs.readFileSync('./wsdl/media_service.wsdl', 'utf8');
            response.writeHead(200, { 'Content-Type': 'text/xml; charset=utf-8' });
            response.end(xml);
        } else if (action == '/onvif/events_service' && request.method == 'GET') {
            let xml = fs.readFileSync('./wsdl/events_service.wsdl', 'utf8');
            response.writeHead(200, { 'Content-Type': 'text/xml; charset=utf-8' });
            response.end(xml);
        } else if (action == '/snapshot.png') {
            let image = fs.readFileSync('./resources/snapshot.png');
            response.writeHead(200, { 'Content-Type': 'image/png' });
            response.end(image, 'binary');
        } else {
            response.writeHead(404, { 'Content-Type': 'text/plain' });
            response.write('404 Not Found\n');
            response.end();
        }
    }

    startHttpServer() {
        this.logger.info(`SERVER: ${this.config.name} - HTTP listening on ${this.config.hostname}:${this.config.ports.server}`);

        this.server = http.createServer(this.listen.bind(this));
        this.server.listen(this.config.ports.server, this.config.hostname);
    }

    enableDebugOutput() {
        this.logger.debug(`SERVER: ${this.config.name} - ONVIF debug output enabled`);
        // this.deviceService.on('request', (request, methodName) => {
        //     this.logger.debug(`SERVER: ${this.config.name} - DeviceService: ${methodName}`);
        // });

        // this.mediaService.on('request', (request, methodName) => {
        //     this.logger.debug(`SERVER: ${this.config.name} -  MediaService: ${methodName}`);
        // });
    }

    startDiscovery() {
        this.discoveryMessageNo = 0;
        this.discoverySocket = dgram.createSocket({ type: 'udp4', reuseAddr: true });

        this.discoverySocket.on('message', (message, remote) => {

            this.logger.debug(`SERVER: ${this.config.name} - Discovery request from ${remote.address}:${remote.port}`);

            xml2js.parseString(message.toString(), { tagNameProcessors: [xml2js['processors'].stripPrefix] }, (err, result) => {
                let probeUuid = result['Envelope']['Header'][0]['MessageID'][0];
                let probeType = '';
                try {
                    probeType = result['Envelope']['Body'][0]['Probe'][0]['Types'][0];
                } catch (err) {
                    probeType = '';
                }

                if (typeof probeType === 'object')
                    probeType = probeType._;

                if (probeType === '' || probeType.indexOf('NetworkVideoTransmitter') > -1) {
                    let response =
                        `<?xml version="1.0" encoding="UTF-8"?>
                        <SOAP-ENV:Envelope xmlns:SOAP-ENV="http://www.w3.org/2003/05/soap-envelope" xmlns:wsa="http://schemas.xmlsoap.org/ws/2004/08/addressing" xmlns:d="http://schemas.xmlsoap.org/ws/2005/04/discovery" xmlns:dn="http://www.onvif.org/ver10/network/wsdl">
                            <SOAP-ENV:Header>
                                <wsa:MessageID>uuid:${uuid.v1()}</wsa:MessageID>
                                <wsa:RelatesTo>${probeUuid}</wsa:RelatesTo>
                                <wsa:To SOAP-ENV:mustUnderstand="true">http://schemas.xmlsoap.org/ws/2004/08/addressing/role/anonymous</wsa:To>
                                <wsa:Action SOAP-ENV:mustUnderstand="true">http://schemas.xmlsoap.org/ws/2005/04/discovery/ProbeMatches</wsa:Action>
                                <d:AppSequence SOAP-ENV:mustUnderstand="true" MessageNumber="${this.discoveryMessageNo}" InstanceId="1234567890"/>
                            </SOAP-ENV:Header>
                            <SOAP-ENV:Body>
                                <d:ProbeMatches>
                                    <d:ProbeMatch>
                                        <wsa:EndpointReference>
                                            <wsa:Address>urn:uuid:${this.config.uuid}</wsa:Address>
                                        </wsa:EndpointReference>
                                        <d:Types>dn:NetworkVideoTransmitter</d:Types>
                                        <d:Scopes>
                                            onvif://www.onvif.org/type/video_encoder
                                            onvif://www.onvif.org/type/ptz
                                            onvif://www.onvif.org/hardware/onvif
                                            onvif://www.onvif.org/name/${this.config.name}
                                            onvif://www.onvif.org/location/
                                        </d:Scopes>
                                        <d:XAddrs>http://${this.config.hostname}:${this.config.ports.server}/onvif/device_service</d:XAddrs>
                                        <d:MetadataVersion>1</d:MetadataVersion>
                                    </d:ProbeMatch>
                                </d:ProbeMatches>
                            </SOAP-ENV:Body>
                        </SOAP-ENV:Envelope>`;

                    this.discoveryMessageNo++;
                    let responseBuffer = Buffer.from(response);
                    // return dgram.createSocket('udp4').send(responseBuffer, 0, responseBuffer.length, remote.port, remote.address);
                    const respSock = dgram.createSocket('udp4');
                    respSock.send(responseBuffer, 0, responseBuffer.length, remote.port, remote.address, () => respSock.close());
                }
            });
        });

        this.discoverySocket.bind(3702, () => {
            return this.discoverySocket.addMembership('239.255.255.250', this.config.hostname);
        });
    }

    getHostname() {
        return this.config.hostname;
    }
};
