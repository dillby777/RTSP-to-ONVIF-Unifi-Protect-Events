function shouldRelayEvent(evt, config) {
  const eventConfig = (config && config.events) || {};

  if (!evt) {
    return false;
  }

  const topicFilter = eventConfig.topic;
  if (topicFilter) {
    const eventTopic = normalizeTopicForFilter(evt.topic);
    const topicFilters = normalizeTopicFilters(topicFilter);
    const matchesTopic = topicFilters.some((filterTopic) => topicMatches(eventTopic, filterTopic));
    if (!matchesTopic) {
      return false;
    }
  }

  const sourceFilter = eventConfig.source;
  if (!sourceFilter) {
    return true;
  }

  const sourceItems = Array.isArray(evt.source) ? evt.source : [];
  const dataItems = Array.isArray(evt.data) ? evt.data : [];
  const expectedName = sourceFilter.name;
  const expectedValue = sourceFilter.value;

  if (!expectedName) {
    return true;
  }

  const anyMatch = (items) => items.some((item) => {
    if (!item || !nameMatches(item.name, expectedName)) {
      return false;
    }
    return valueMatches(item.value, expectedValue);
  });

  return anyMatch(sourceItems) || anyMatch(dataItems);
}

function nameMatches(actualName, expectedName) {
  const actual = String(actualName || '').trim();
  const expected = String(expectedName || '').trim();
  if (!actual || !expected) {
    return false;
  }

  if (expected === '*') {
    return true;
  }

  if (actual === expected) {
    return true;
  }

  const actualLower = actual.toLowerCase();
  const expectedLower = expected.toLowerCase();
  if (actualLower === expectedLower) {
    return true;
  }

  const CHANNEL_ALIASES = new Set([
    'channel',
    'source',
    'videosourceconfigurationtoken',
    'videoanalyticsconfigurationtoken',
    'rule'
  ]);

  return CHANNEL_ALIASES.has(actualLower) && CHANNEL_ALIASES.has(expectedLower);
}

function valueMatches(actualValue, expectedValue) {
  const actualRaw = String(actualValue == null ? '' : actualValue).trim();
  const expectedRaw = String(expectedValue == null ? '' : expectedValue).trim();

  // YAML may parse unquoted 00000/00100 as 0/100. Treat integer filter values
  // as potential 5-digit channel tokens as well.
  const numericExpectedToken = normalizeNumericExpectedToken(expectedValue);
  if (numericExpectedToken) {
    return actualRaw === numericExpectedToken;
  }

  // When users provide an explicit Dahua-style token (00000/00100/00200...),
  // honor it strictly so channels do not cross-match between cameras.
  if (isExplicitChannelToken(expectedRaw)) {
    return actualRaw === expectedRaw;
  }

  const actualAliases = buildValueAliases(actualValue);
  const expectedAliases = buildValueAliases(expectedValue);

  for (const alias of actualAliases) {
    if (expectedAliases.has(alias)) {
      return true;
    }
  }

  return false;
}

function isExplicitChannelToken(value) {
  if (!value) {
    return false;
  }

  // Five-digit zero-padded channel token format used by many Dahua events.
  return /^\d{5}$/.test(value);
}

function normalizeNumericExpectedToken(value) {
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 0 || value > 99999) {
    return null;
  }

  // Treat 0 and N00 values as token-like encodings from unquoted YAML
  // identifiers (00000, 00100, 00200...). Keep plain channel numbers such as
  // 1/2/3 in flexible alias matching mode.
  if (value !== 0 && value % 100 !== 0) {
    return null;
  }

  return String(value).padStart(5, '0');
}

function buildValueAliases(value) {
  const aliases = new Set();
  const raw = String(value == null ? '' : value).trim();
  if (!raw) {
    return aliases;
  }

  aliases.add(raw);
  aliases.add(raw.toLowerCase());

  const numberMatch = raw.match(/\d+/);
  if (numberMatch) {
    addNumericAliases(aliases, numberMatch[0]);
  }

  if (!/^\d+$/.test(raw)) {
    return aliases;
  }

  addNumericAliases(aliases, raw);

  return aliases;
}

function addNumericAliases(aliases, numericText) {
  const raw = String(numericText || '').trim();
  if (!raw || !/^\d+$/.test(raw)) {
    return;
  }

  const numericValue = Number.parseInt(raw, 10);
  aliases.add(String(numericValue));

  const noLeadingZeros = raw.replace(/^0+/, '') || '0';
  aliases.add(noLeadingZeros);

  const noTrailingZeros = raw.replace(/0+$/, '') || '0';
  aliases.add(noTrailingZeros);

  const noLeadingAndTrailingZeros = raw.replace(/^0+/, '').replace(/0+$/, '') || '0';
  aliases.add(noLeadingAndTrailingZeros);

  let dividedByHundreds = numericValue;
  while (dividedByHundreds !== 0 && dividedByHundreds % 100 === 0) {
    dividedByHundreds = dividedByHundreds / 100;
    aliases.add(String(dividedByHundreds));
  }

  // Dahua and similar vendors often encode multi-channel ids as
  // 00000/00100/00200... where users usually configure channels as 1/2/3....
  // Add 1-based aliases so 00100 can match filter value 2, etc.
  const looksLikeHundredsChannelToken = /^0*\d+00$/.test(raw) || /^0+$/.test(raw);
  if (looksLikeHundredsChannelToken) {
    const zeroBasedChannel = Math.floor(numericValue / 100);
    aliases.add(String(zeroBasedChannel + 1));
  }
}

function normalizeTopicFilters(topicFilter) {
  if (Array.isArray(topicFilter)) {
    return topicFilter
      .map((value) => normalizeTopicForFilter(value))
      .filter(Boolean);
  }

  return String(topicFilter)
    .split(',')
    .map((value) => normalizeTopicForFilter(value))
    .filter(Boolean);
}

function normalizeTopicForFilter(topic) {
  let normalized = String(topic || '').trim();
  if (!normalized) {
    return '';
  }

  const KNOWN_TOPIC_FIXES = {
    'tns1:RuleEngine/CellMotionDetectro/Motion': 'tns1:RuleEngine/CellMotionDetector/Motion',
    'RuleEngine/CellMotionDetectro/Motion': 'tns1:RuleEngine/CellMotionDetector/Motion'
  };
  if (KNOWN_TOPIC_FIXES[normalized]) {
    return KNOWN_TOPIC_FIXES[normalized];
  }

  if (!normalized.startsWith('tns1:')) {
    normalized = /^[A-Za-z0-9]+:/.test(normalized)
      ? normalized.replace(/^[A-Za-z0-9]+:/, 'tns1:')
      : 'tns1:' + normalized;
  }

  return normalized;
}

function topicMatches(eventTopic, filterTopic) {
  if (!eventTopic || !filterTopic) {
    return false;
  }

  if (filterTopic === '*') {
    return true;
  }

  if (filterTopic.endsWith('*')) {
    return eventTopic.startsWith(filterTopic.slice(0, -1));
  }

  return eventTopic === filterTopic;
}

module.exports = {
  shouldRelayEvent
};
