const http = require('http');
const https = require('https');
const crypto = require('crypto');
const xml2js = require('xml2js');
const EventEmitter = require('events');

// Connects to a real ONVIF camera's Events service, keeps a PullPoint
// subscription alive, and re-emits every NotificationMessage it receives
// so OnvifServer can relay them on to whatever is pulling from us
// (e.g. UniFi Protect).
module.exports = class OnvifEventClient extends EventEmitter {
    constructor(logger, name, config) {
        super();
        this.logger = logger;
        this.name = name;
        this.config = config; // { hostname, port, path, username, password, https, retrySeconds }
        this.running = false;
        this.pullPointAddress = null;
        this.retryDelayMs = (config.retrySeconds || 10) * 1000;
        this.pullTimeoutSeconds = 30;
        this.messageLimit = 50;
        this.health = {
            pulls: 0,
            pullsWithMessages: 0,
            totalMessages: 0,
            lastMessageAt: null,
            lastPullAt: null,
            lastHealthLogAt: 0
        };
    }

    start() {
        if (this.running)
            return;
        this.running = true;
        this._run();
    }

    stop() {
        this.running = false;
        if (this.pullPointAddress) {
            this._unsubscribe(this.pullPointAddress).catch(() => { });
        }
    }

    async _run() {
        while (this.running) {
            try {
                await this._connectAndSubscribe();
                this.emit('status', `Connected to source camera events at ${this.pullPointAddress}`);
                await this._pullForever();
            } catch (err) {
                this.emit('status', `Event relay error: ${err.message}`);
            }
            this.pullPointAddress = null;
            if (this.running)
                await sleep(this.retryDelayMs);
        }
    }

    async _connectAndSubscribe() {
        let eventsXAddr = await this._discoverEventsXAddr();
        let normalizedXAddr = this._normalizeServiceAddress(eventsXAddr);
        let sub = await this._createPullPointSubscription(normalizedXAddr);
        this.pullPointAddress = sub.address || normalizedXAddr;
    }

    async _pullForever() {
        let pullsSinceRenew = 0;
        // Some cameras don't actually block for the requested Timeout on
        // PullMessages (they just return immediately with no messages). Without
        // pacing that turns into a tight request loop hammering the camera, so
        // we enforce a minimum spacing between calls based on how long the
        // camera itself took to respond.
        let minCycleMs = Math.min(this.pullTimeoutSeconds * 1000, 5000);

        while (this.running) {
            let startedAt = Date.now();
            let messages = await this._pullMessages(this.pullPointAddress);
            this.health.pulls++;
            this.health.lastPullAt = Date.now();
            if (messages.length > 0) {
                this.health.pullsWithMessages++;
                this.health.totalMessages += messages.length;
                this.health.lastMessageAt = Date.now();
            }

            let now = Date.now();
            if (now - this.health.lastHealthLogAt >= 60 * 1000) {
                this.health.lastHealthLogAt = now;
                let secondsSinceMessage = this.health.lastMessageAt
                    ? Math.floor((now - this.health.lastMessageAt) / 1000)
                    : 'never';
                this.emit('status', `Pull health pulls=${this.health.pulls} pullsWithMessages=${this.health.pullsWithMessages} totalMessages=${this.health.totalMessages} lastMessage=${secondsSinceMessage}s`);
            }

            if (process.env.DEBUG && messages.length > 0)
                this.emit('status', `Received ${messages.length} source event(s)`);
            for (let message of messages)
                this.emit('event', message);

            let elapsedMs = Date.now() - startedAt;
            if (elapsedMs < minCycleMs)
                await sleep(minCycleMs - elapsedMs);

            // Renew every ~20 pulls as a safety net in case the camera doesn't
            // treat active pulling as keeping the subscription alive.
            pullsSinceRenew++;
            if (pullsSinceRenew >= 20) {
                pullsSinceRenew = 0;
                try {
                    await this._renew(this.pullPointAddress);
                } catch (err) {
                    // If renew fails, force a fresh subscribe on the next loop.
                    throw err;
                }
            }
        }
    }

    // ---- Discovery ----

    async _discoverEventsXAddr() {
        let body = `    <tds:GetCapabilities xmlns:tds="http://www.onvif.org/ver10/device/wsdl">
      <tds:Category>Events</tds:Category>
    </tds:GetCapabilities>`;

        let deviceServiceUrl = this._buildUrl(this.config.path || '/onvif/device_service');
        let result = await this._soapRequest(deviceServiceUrl, body);

        let xAddr = this._deepFind(result, 'Events', 'XAddr');
        if (!xAddr)
            throw new Error('Source camera did not advertise an Events service (no XAddr under Capabilities/Events)');

        return xAddr;
    }

    _normalizeServiceAddress(address) {
        if (!address)
            return address;

        if (/^https?:\/\//i.test(address))
            return address;

        let protocol = this.config.https ? 'https' : 'http';
        let base = `${protocol}://${this.config.hostname}:${this.config.port}`;
        return address.startsWith('/') ? `${base}${address}` : `${base}/${address}`;
    }

    // ---- PullPoint lifecycle ----

    async _createPullPointSubscription(eventsXAddr) {
        let body = `    <tev:CreatePullPointSubscription xmlns:tev="http://www.onvif.org/ver10/events/wsdl">
      <tev:InitialTerminationTime>PT600S</tev:InitialTerminationTime>
    </tev:CreatePullPointSubscription>`;

        let result = await this._soapRequest(eventsXAddr, body);
        let address = this._deepFind(result, 'SubscriptionReference', 'Address');
        return { address: address || eventsXAddr };
    }

    async _pullMessages(pullPointAddress) {
        let body = `    <tev:PullMessages xmlns:tev="http://www.onvif.org/ver10/events/wsdl">
      <tev:Timeout>PT${this.pullTimeoutSeconds}S</tev:Timeout>
      <tev:MessageLimit>${this.messageLimit}</tev:MessageLimit>
    </tev:PullMessages>`;

        let result = await this._soapRequest(pullPointAddress, body, this.pullTimeoutSeconds + 15);
        let notifications = this._collectNotifications(result);
        return notifications;
    }

    async _renew(pullPointAddress) {
        let body = `    <wsnt:Renew xmlns:wsnt="http://docs.oasis-open.org/wsn/b-2">
      <wsnt:TerminationTime>PT600S</wsnt:TerminationTime>
    </wsnt:Renew>`;
        await this._soapRequest(pullPointAddress, body);
    }

    async _unsubscribe(pullPointAddress) {
        let body = `    <wsnt:Unsubscribe xmlns:wsnt="http://docs.oasis-open.org/wsn/b-2"/>`;
        await this._soapRequest(pullPointAddress, body).catch(() => { });
    }

    // ---- Parsing ----

    // Walk the parsed (prefix-stripped) response looking for
    // parent[0][child][0], tolerating arbitrary nesting depth.
    _deepFind(node, parentTag, childTag) {
        if (!node || typeof node !== 'object')
            return undefined;

        if (Array.isArray(node)) {
            for (let item of node) {
                let found = this._deepFind(item, parentTag, childTag);
                if (found)
                    return found;
            }
            return undefined;
        }

        if (node[parentTag]) {
            let parent = node[parentTag][0];
            if (parent && parent[childTag]) {
                let value = parent[childTag][0];
                return typeof value === 'string' ? value : (value && value._);
            }
        }

        for (let key of Object.keys(node)) {
            let found = this._deepFind(node[key], parentTag, childTag);
            if (found)
                return found;
        }
        return undefined;
    }

    _collectNotifications(result) {
        let notifications = [];
        let list = this._findAll(result, 'NotificationMessage');

        for (let notification of list) {
            try {
                let messageContainer = notification['Message'] && notification['Message'][0];
                let message = messageContainer && (messageContainer['Message'] && messageContainer['Message'][0] || messageContainer);
                let payload = message || messageContainer || notification;

                let topic = this._extractTextValue(notification, 'Topic') || this._extractTextValue(messageContainer, 'Topic') || this._extractTextValue(message, 'Topic');
                if (!topic) {
                    if (process.env.DEBUG)
                        this.emit('status', `Dropped notification with missing Topic: ${JSON.stringify(notification).slice(0, 300)}`);
                    continue;
                }

                let attrs = (payload && payload['$']) || {};
                let source = this._extractSimpleItems((message && message['Source'] && message['Source'][0]) || (messageContainer && messageContainer['Source'] && messageContainer['Source'][0]) || (notification['Source'] && notification['Source'][0]));
                let data = this._extractSimpleItems((message && message['Data'] && message['Data'][0]) || (messageContainer && messageContainer['Data'] && messageContainer['Data'][0]) || (notification['Data'] && notification['Data'][0]));

                notifications.push({
                    topic: topic.trim(),
                    utcTime: attrs.UtcTime || new Date().toISOString(),
                    propertyOperation: attrs.PropertyOperation || 'Changed',
                    source,
                    data
                });
            } catch (err) {
                this.emit('status', `Failed to parse a notification message: ${err.message}`);
            }
        }
        return notifications;
    }

    _extractTextValue(node, tag) {
        if (!node || typeof node !== 'object')
            return undefined;

        let value = node[tag];
        if (!value)
            return undefined;

        let first = value[0];
        if (typeof first === 'string')
            return first;
        if (first && typeof first === 'object') {
            if (typeof first._ === 'string')
                return first._;
            if (first['$'] && first['$'].Value)
                return first['$'].Value;
        }
        return undefined;
    }

    _extractSimpleItems(container) {
        let items = [];
        if (!container || typeof container !== 'object')
            return items;

        let simpleItems = container['SimpleItem'] || container['Item'] || [];
        for (let simpleItem of simpleItems) {
            let attrs = simpleItem && simpleItem['$'] ? simpleItem['$'] : {};
            if (attrs.Name !== undefined)
                items.push({ name: attrs.Name, value: attrs.Value });
        }
        return items;
    }

    _findAll(node, tag) {
        let results = [];
        if (!node || typeof node !== 'object')
            return results;

        if (Array.isArray(node)) {
            for (let item of node)
                results.push(...this._findAll(item, tag));
            return results;
        }

        if (node[tag])
            results.push(...node[tag]);

        for (let key of Object.keys(node)) {
            if (key === tag || key === '$')
                continue;
            results.push(...this._findAll(node[key], tag));
        }
        return results;
    }

    // ---- Transport ----

    _buildUrl(path) {
        let protocol = this.config.https ? 'https' : 'http';
        return `${protocol}://${this.config.hostname}:${this.config.port}${path}`;
    }

    _buildSecurityHeader() {
        if (!this.config.username)
            return '';

        let nonceBuffer = crypto.randomBytes(16);
        let created = new Date().toISOString();
        let digest = crypto.createHash('sha1')
            .update(Buffer.concat([nonceBuffer, Buffer.from(created, 'utf8'), Buffer.from(this.config.password || '', 'utf8')]))
            .digest('base64');

        return `  <s:Header>
    <Security s:mustUnderstand="1" xmlns="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-secext-1.0.xsd">
      <UsernameToken>
        <Username>${xmlEscape(this.config.username)}</Username>
        <Password Type="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-username-token-profile-1.0#PasswordDigest">${digest}</Password>
        <Nonce EncodingType="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-soap-message-security-1.0#Base64Binary">${nonceBuffer.toString('base64')}</Nonce>
        <Created xmlns="http://docs.oasis-open.org/wss/2004/01/oasis-200401-wss-wssecurity-utility-1.0.xsd">${created}</Created>
      </UsernameToken>
    </Security>
  </s:Header>
`;
    }

    _soapRequest(targetUrl, bodyXml, timeoutSeconds) {
        return new Promise((resolve, reject) => {
            let parsed;
            try {
                parsed = new URL(targetUrl);
            } catch (err) {
                return reject(new Error(`Invalid ONVIF service address received from source camera: ${targetUrl}`));
            }

            let envelope = `<?xml version="1.0" encoding="UTF-8"?>
<s:Envelope xmlns:s="http://www.w3.org/2003/05/soap-envelope">
${this._buildSecurityHeader()}  <s:Body>
${bodyXml}
  </s:Body>
</s:Envelope>`;

            let requestBody = Buffer.from(envelope, 'utf8');
            let transport = parsed.protocol === 'https:' ? https : http;

            let req = transport.request({
                hostname: parsed.hostname,
                port: parsed.port || (parsed.protocol === 'https:' ? 443 : 80),
                path: `${parsed.pathname}${parsed.search || ''}`,
                method: 'POST',
                headers: {
                    'Content-Type': 'application/soap+xml; charset=utf-8',
                    'Content-Length': requestBody.length
                },
                timeout: (timeoutSeconds || 15) * 1000
            }, (res) => {
                let chunks = [];
                res.on('data', (chunk) => chunks.push(chunk));
                res.on('end', () => {
                    let text = Buffer.concat(chunks).toString('utf8');
                    if (res.statusCode >= 200 && res.statusCode < 300) {
                        xml2js.parseString(text, { tagNameProcessors: [xml2js['processors'].stripPrefix], explicitArray: true }, (err, result) => {
                            if (err)
                                return reject(new Error(`Failed to parse ONVIF response: ${err.message}`));
                            resolve(result);
                        });
                    } else {
                        reject(new Error(`ONVIF request to ${targetUrl} failed with HTTP ${res.statusCode}: ${text.slice(0, 300)}`));
                    }
                });
            });

            req.on('timeout', () => req.destroy(new Error(`ONVIF request to ${targetUrl} timed out`)));
            req.on('error', (err) => reject(err));
            req.write(requestBody);
            req.end();
        });
    }
};

function xmlEscape(value) {
    return String(value)
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;')
        .replace(/'/g, '&apos;');
}

function sleep(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
}
