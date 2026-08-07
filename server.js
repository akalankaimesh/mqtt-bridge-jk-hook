require("dotenv").config();
const express = require("express");
const cors = require("cors");
const mqtt = require("mqtt");
const path = require("path");
const os = require("os");

const app = express();
app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

const PORT = Number.parseInt(process.env.PORT || "3000", 10);
const configuredTopicFilter = (process.env.MQTT_TOPIC || "#").trim();
const configuredTopicFiltersCsv = (process.env.MQTT_TOPICS || "").trim();
const topicFilters = (configuredTopicFiltersCsv
  ? configuredTopicFiltersCsv.split(",").map((topic) => topic.trim()).filter(Boolean)
  : [configuredTopicFilter]
).map((topic) => (topic.endsWith("/") ? `${topic}#` : topic));
const controlBearerToken = (process.env.CONTROL_BEARER_TOKEN || "").trim();
const toggleRateLimitWindowMs = Number.parseInt(process.env.TOGGLE_RATE_LIMIT_WINDOW_MS || "60000", 10);
const toggleRateLimitMax = Number.parseInt(process.env.TOGGLE_RATE_LIMIT_MAX || "10", 10);
const bmsStaleAfterMs = Number.parseInt(process.env.BMS_STALE_AFTER_MS || "300000", 10);
const mqttKeepaliveSeconds = Number.parseInt(process.env.MQTT_KEEPALIVE_SECONDS || "30", 10);
const mqttReconnectMs = Number.parseInt(process.env.MQTT_RECONNECT_MS || "5000", 10);
const mqttConnectTimeoutMs = Number.parseInt(process.env.MQTT_CONNECT_TIMEOUT_MS || "20000", 10);
const mqttClientId =
  (process.env.MQTT_CLIENT_ID || `${os.hostname()}-${process.pid}-${Math.random().toString(16).slice(2, 8)}`).trim();
const inferredTopicBase = (topicFilters[0] || "#")
  .replace(/\/+$/, "")
  .replace(/\/\#$/, "")
  .replace(/\/\+$/, "")
  .replace(/\/$/, "");
const explicitSocOutputCommandTopic = (process.env.SOC_OUTPUT_COMMAND_TOPIC || "").trim();
const explicitSocOutputCommandTopics = (process.env.SOC_OUTPUT_COMMAND_TOPICS || "")
  .split(",")
  .map((topic) => topic.trim())
  .filter(Boolean);
let activeTopicBase = inferredTopicBase;

// In-memory cache with the latest MQTT packet.
let latestData = {
  status: "waiting_for_data",
  timestamp: null,
  topic: null,
  payload: {}
};

const bmsData = {
  status: "waiting_for_data",
  timestamp: null,
  source_topic: null,
  last_message_at: null,
  last_bms_update_at: null,
  device_online: null,
  field_timestamps: {
    total_voltage: null,
    current: null,
    state_of_charge: null,
    inverter_on: null,
    bms_errors: null
  },
  total_voltage: null,
  current: null,
  state_of_charge: null,
  charging_allowed: null,
  discharging_allowed: null,
  active_balancer: null,
  inverter_on: null,
  bms_errors: null,
  raw_topics: {}
};

const toggleRateLimitStore = new Map();
const mqttStats = {
  connectCount: 0,
  disconnectCount: 0,
  reconnectCount: 0,
  errorCount: 0,
  lastConnectedAt: null,
  lastDisconnectedAt: null,
  lastError: null
};

function toNumberOrNull(value) {
  if (typeof value === "number" && Number.isFinite(value)) {
    return value;
  }

  if (typeof value === "string") {
    const parsed = Number.parseFloat(value);
    if (Number.isFinite(parsed)) {
      return parsed;
    }
  }

  return null;
}

function toBoolOrNull(value) {
  if (typeof value === "boolean") {
    return value;
  }

  if (typeof value === "string") {
    const normalized = value.trim().toLowerCase();
    if (["on", "true", "1", "enabled"].includes(normalized)) {
      return true;
    }
    if (["off", "false", "0", "disabled"].includes(normalized)) {
      return false;
    }
  }

  if (typeof value === "number") {
    if (value === 1) {
      return true;
    }
    if (value === 0) {
      return false;
    }
  }

  return null;
}

function setNumericField(field, value) {
  const numberValue = toNumberOrNull(value);
  if (numberValue !== null) {
    const nowIso = new Date().toISOString();
    bmsData[field] = numberValue;
    bmsData.last_bms_update_at = nowIso;
    if (Object.prototype.hasOwnProperty.call(bmsData.field_timestamps, field)) {
      bmsData.field_timestamps[field] = nowIso;
    }
  }
}

function setBooleanField(field, value) {
  const boolValue = toBoolOrNull(value);
  if (boolValue !== null) {
    const nowIso = new Date().toISOString();
    bmsData[field] = boolValue;
    bmsData.last_bms_update_at = nowIso;
    if (Object.prototype.hasOwnProperty.call(bmsData.field_timestamps, field)) {
      bmsData.field_timestamps[field] = nowIso;
    }
  }
}

function setTextField(field, value) {
  if (value === null || value === undefined) {
    return;
  }

  const nowIso = new Date().toISOString();
  bmsData[field] = String(value);
  bmsData.last_bms_update_at = nowIso;
  if (Object.prototype.hasOwnProperty.call(bmsData.field_timestamps, field)) {
    bmsData.field_timestamps[field] = nowIso;
  }
}

function getBmsSnapshot() {
  const now = Date.now();
  const requiredFields = ["total_voltage", "current", "state_of_charge"];
  const hasRecentCoreFields = requiredFields.every((field) => {
    const ts = bmsData.field_timestamps[field];
    const tsMs = ts ? Date.parse(ts) : NaN;
    return Number.isFinite(tsMs) && now - tsMs <= bmsStaleAfterMs;
  });

  // Prefer real data freshness over retained status topic noise.
  const isLive = hasRecentCoreFields;

  if (isLive) {
    return {
      ...bmsData,
      status: "success",
      is_live: true,
      is_stale: false
    };
  }

  return {
    ...bmsData,
    status: "stale",
    is_live: false,
    is_stale: true
  };
}

function updateBmsFromTopic(topic, parsedPayload) {
  const normalizedTopic = topic.toLowerCase();
  const textPayload = typeof parsedPayload === "string" ? parsedPayload : JSON.stringify(parsedPayload);

  const nowIso = new Date().toISOString();
  bmsData.timestamp = nowIso;
  bmsData.last_message_at = nowIso;
  bmsData.source_topic = topic;
  bmsData.status = "success";

  // Any non-status packet from this device means it is currently online.
  if (!normalizedTopic.endsWith("/status")) {
    bmsData.device_online = true;
  }

  bmsData.raw_topics[topic] = {
    timestamp: bmsData.timestamp,
    payload: parsedPayload
  };

  // Exact topic mapping based on ESPHome names in the provided YAML.
  if (normalizedTopic.endsWith("/sensor/bms_total_voltage/state")) {
    setNumericField("total_voltage", parsedPayload);
  }

  if (normalizedTopic.endsWith("/sensor/bms_state_of_charge/state")) {
    setNumericField("state_of_charge", parsedPayload);
  }

  if (normalizedTopic.endsWith("/sensor/bms_current/state")) {
    setNumericField("current", parsedPayload);
  }

  if (normalizedTopic.endsWith("/switch/bms_charging_allowed/state")) {
    setBooleanField("charging_allowed", parsedPayload);
  }

  if (normalizedTopic.endsWith("/switch/bms_discharging_allowed/state")) {
    setBooleanField("discharging_allowed", parsedPayload);
  }

  if (normalizedTopic.endsWith("/switch/bms_active_balancer/state")) {
    setBooleanField("active_balancer", parsedPayload);
  }

  if (normalizedTopic.endsWith("/sensor/bms_errors/state")) {
    setTextField("bms_errors", parsedPayload);
  }

  if (
    normalizedTopic.endsWith("/switch/soc_controlled_output/state") ||
    normalizedTopic.endsWith("/switch/voltage_controlled_output/state")
  ) {
    setBooleanField("inverter_on", parsedPayload);
  }

  if (normalizedTopic.endsWith("/status")) {
    const statusValue = String(parsedPayload).trim().toLowerCase();
    if (statusValue === "online") {
      bmsData.device_online = true;
    } else if (statusValue === "offline") {
      bmsData.device_online = false;
    }
  }

  // If a JSON object is published on a single topic, pick known JK-BMS keys directly.
  if (parsedPayload && typeof parsedPayload === "object" && !Array.isArray(parsedPayload)) {
    if (Object.prototype.hasOwnProperty.call(parsedPayload, "total_voltage")) {
      setNumericField("total_voltage", parsedPayload.total_voltage);
    }
    if (Object.prototype.hasOwnProperty.call(parsedPayload, "current")) {
      setNumericField("current", parsedPayload.current);
    }
    if (Object.prototype.hasOwnProperty.call(parsedPayload, "state_of_charge")) {
      setNumericField("state_of_charge", parsedPayload.state_of_charge);
    }
    if (Object.prototype.hasOwnProperty.call(parsedPayload, "charging_allowed")) {
      setBooleanField("charging_allowed", parsedPayload.charging_allowed);
    }
    if (Object.prototype.hasOwnProperty.call(parsedPayload, "discharging_allowed")) {
      setBooleanField("discharging_allowed", parsedPayload.discharging_allowed);
    }
    if (Object.prototype.hasOwnProperty.call(parsedPayload, "active_balancer")) {
      setBooleanField("active_balancer", parsedPayload.active_balancer);
    }
    if (Object.prototype.hasOwnProperty.call(parsedPayload, "inverter_on")) {
      setBooleanField("inverter_on", parsedPayload.inverter_on);
    }
    if (Object.prototype.hasOwnProperty.call(parsedPayload, "bms_errors")) {
      setTextField("bms_errors", parsedPayload.bms_errors);
    }
  }

  // Keep reference for debugging/visibility when payload is plain text.
  if (typeof parsedPayload === "string" && textPayload.length > 0) {
    bmsData.raw_topics[topic].payload = parsedPayload;
  }
}

function deriveTopicBase(topic) {
  return topic
    .replace(/\/(sensor|switch|binary_sensor|number|button|text_sensor)\/[^/]+\/(state|command|set)$/i, "")
    .replace(/\/status$/i, "");
}

function getSocOutputCommandTopics() {
  if (explicitSocOutputCommandTopic) {
    return [explicitSocOutputCommandTopic];
  }

  if (explicitSocOutputCommandTopics.length > 0) {
    return explicitSocOutputCommandTopics;
  }

  const base = activeTopicBase || inferredTopicBase;
  return [
    `${base}/switch/soc_controlled_output/command`,
    `${base}/switch/voltage_controlled_output/command`
  ];
}

function requireControlBearerToken(req, res, next) {
  if (!controlBearerToken) {
    return res.status(500).json({
      status: "error",
      message: "CONTROL_BEARER_TOKEN is not configured"
    });
  }

  const authHeader = req.headers.authorization || "";
  const [scheme, token] = authHeader.split(" ");
  if (scheme !== "Bearer" || !token || token !== controlBearerToken) {
    return res.status(401).json({
      status: "error",
      message: "Unauthorized"
    });
  }

  return next();
}

function limitToggleRequests(req, res, next) {
  const now = Date.now();
  const key = req.ip || "unknown";
  const entry = toggleRateLimitStore.get(key);

  if (!entry || now - entry.windowStart > toggleRateLimitWindowMs) {
    toggleRateLimitStore.set(key, { windowStart: now, count: 1 });
    return next();
  }

  if (entry.count >= toggleRateLimitMax) {
    const retryAfterSeconds = Math.ceil((toggleRateLimitWindowMs - (now - entry.windowStart)) / 1000);
    res.set("Retry-After", String(retryAfterSeconds));
    return res.status(429).json({
      status: "error",
      message: "Too many toggle requests"
    });
  }

  entry.count += 1;
  return next();
}

const brokerUrl = process.env.HIVEMQ_URL;
const mqttOptions = {
  clientId: mqttClientId,
  username: process.env.HIVEMQ_USERNAME,
  password: process.env.HIVEMQ_PASSWORD,
  rejectUnauthorized: true,
  keepalive: mqttKeepaliveSeconds,
  reconnectPeriod: mqttReconnectMs,
  connectTimeout: mqttConnectTimeoutMs,
  clean: true,
  resubscribe: true
};

if (!brokerUrl || !mqttOptions.username || !mqttOptions.password) {
  console.error("Missing required environment variables. Check HIVEMQ_URL, HIVEMQ_USERNAME, and HIVEMQ_PASSWORD.");
  process.exit(1);
}

const client = mqtt.connect(brokerUrl, mqttOptions);

client.on("connect", () => {
  mqttStats.connectCount += 1;
  mqttStats.lastConnectedAt = new Date().toISOString();
  console.log(`Connected to HiveMQ Cloud broker (clientId: ${mqttClientId}).`);
  client.subscribe(topicFilters, (err) => {
    if (err) {
      console.error("Failed to subscribe:", err.message);
      return;
    }
    console.log(`Subscribed to topic filters: ${topicFilters.join(", ")}`);
  });
});

client.on("message", (topic, message) => {
  const raw = message.toString();
  let parsedPayload;
  const detectedBase = deriveTopicBase(topic);
  if (detectedBase) {
    activeTopicBase = detectedBase;
  }

  try {
    parsedPayload = JSON.parse(raw);
    latestData = {
      status: "success",
      timestamp: new Date().toISOString(),
      topic,
      payload: parsedPayload
    };
  } catch {
    parsedPayload = raw;
    latestData = {
      status: "success",
      timestamp: new Date().toISOString(),
      topic,
      payload: raw
    };
  }

  updateBmsFromTopic(topic, parsedPayload);
});

client.on("reconnect", () => {
  mqttStats.reconnectCount += 1;
  console.log("Reconnecting to HiveMQ...");
});

client.on("offline", () => {
  console.warn("MQTT client is offline.");
});

client.on("close", () => {
  mqttStats.disconnectCount += 1;
  mqttStats.lastDisconnectedAt = new Date().toISOString();
  console.log("MQTT connection closed.");
});

client.on("end", () => {
  mqttStats.lastDisconnectedAt = new Date().toISOString();
  console.log("MQTT client ended.");
});

client.on("error", (err) => {
  mqttStats.errorCount += 1;
  mqttStats.lastError = err.message;
  console.error("MQTT error:", err.message);
});

app.get("/api/data", (req, res) => {
  const bmsSnapshot = getBmsSnapshot();
  res.json({
    ...latestData,
    bms: {
      total_voltage: bmsSnapshot.total_voltage,
      current: bmsSnapshot.current,
      state_of_charge: bmsSnapshot.state_of_charge,
      charging_allowed: bmsSnapshot.charging_allowed,
      discharging_allowed: bmsSnapshot.discharging_allowed,
      active_balancer: bmsSnapshot.active_balancer,
      inverter_on: bmsSnapshot.inverter_on,
      bms_errors: bmsSnapshot.bms_errors,
      is_live: bmsSnapshot.is_live,
      is_stale: bmsSnapshot.is_stale,
      device_online: bmsSnapshot.device_online,
      last_bms_update_at: bmsSnapshot.last_bms_update_at
    }
  });
});

app.get("/api/bms", (req, res) => {
  res.json(getBmsSnapshot());
});

app.get("/bms/relay-data", (req, res) => {
  const bmsSnapshot = getBmsSnapshot();
  res.json({
    soc: bmsSnapshot.is_live ? bmsSnapshot.state_of_charge : null,
    total_voltage: bmsSnapshot.is_live ? bmsSnapshot.total_voltage : null,
    current: bmsSnapshot.is_live ? bmsSnapshot.current : null,
    soc_controlled_output: bmsSnapshot.is_live ? bmsSnapshot.inverter_on : null,
    bms_errors: bmsSnapshot.is_live ? bmsSnapshot.bms_errors : null,
    is_live: bmsSnapshot.is_live,
    last_known_soc: bmsSnapshot.state_of_charge,
    last_known_total_voltage: bmsSnapshot.total_voltage,
    last_known_current: bmsSnapshot.current,
    last_known_soc_controlled_output: bmsSnapshot.inverter_on,
    last_known_bms_errors: bmsSnapshot.bms_errors,
    last_bms_update_at: bmsSnapshot.last_bms_update_at,
    device_online: bmsSnapshot.device_online
  });
});

app.post("/bms/soc-output/toggle", requireControlBearerToken, limitToggleRequests, (req, res) => {
  if (!client.connected) {
    return res.status(503).json({
      status: "error",
      message: "MQTT client is not connected"
    });
  }

  const requestedState = req.body?.state;
  let targetState;

  if (requestedState !== undefined) {
    targetState = toBoolOrNull(requestedState);
    if (targetState === null) {
      return res.status(400).json({
        status: "error",
        message: "Invalid state. Use true/false, on/off, or 1/0"
      });
    }
  } else {
    if (bmsData.inverter_on === null) {
      return res.status(409).json({
        status: "error",
        message: "Current SOC output state unknown. Provide state in request body."
      });
    }
    targetState = !bmsData.inverter_on;
  }

  const payload = targetState ? "ON" : "OFF";
  const topics = Array.from(new Set(getSocOutputCommandTopics().filter(Boolean)));
  let completed = 0;
  let firstError = null;

  topics.forEach((topic) => {
    client.publish(topic, payload, { qos: 1, retain: false }, (err) => {
      if (err && !firstError) {
        firstError = err;
      }

      completed += 1;
      if (completed !== topics.length) {
        return;
      }

      if (firstError) {
        return res.status(500).json({
          status: "error",
          message: "Failed to publish toggle command",
          details: firstError.message
        });
      }

      bmsData.inverter_on = targetState;

      return res.json({
        status: "success",
        soc_output: targetState,
        payload,
        topics
      });
    });
  });
});

app.get("/api/health", (req, res) => {
  res.json({
    status: "ok",
    mqttConnected: client.connected,
    topic: topicFilters.length === 1 ? topicFilters[0] : topicFilters,
    activeTopicBase,
    clientId: mqttClientId,
    mqtt: mqttStats,
    timestamp: new Date().toISOString()
  });
});

app.get("/", (req, res) => {
  res.sendFile(path.join(__dirname, "public", "index.html"));
});

app.listen(PORT, () => {
  console.log(`Bridge API listening on port ${PORT}`);
});
