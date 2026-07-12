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
const topicFilter = configuredTopicFilter.endsWith("/") ? `${configuredTopicFilter}#` : configuredTopicFilter;
const controlBearerToken = (process.env.CONTROL_BEARER_TOKEN || "").trim();
const toggleRateLimitWindowMs = Number.parseInt(process.env.TOGGLE_RATE_LIMIT_WINDOW_MS || "60000", 10);
const toggleRateLimitMax = Number.parseInt(process.env.TOGGLE_RATE_LIMIT_MAX || "10", 10);
const mqttKeepaliveSeconds = Number.parseInt(process.env.MQTT_KEEPALIVE_SECONDS || "30", 10);
const mqttReconnectMs = Number.parseInt(process.env.MQTT_RECONNECT_MS || "5000", 10);
const mqttConnectTimeoutMs = Number.parseInt(process.env.MQTT_CONNECT_TIMEOUT_MS || "20000", 10);
const mqttClientId =
  (process.env.MQTT_CLIENT_ID || `${os.hostname()}-${process.pid}-${Math.random().toString(16).slice(2, 8)}`).trim();
const inferredTopicBase = topicFilter
  .replace(/\/+$/, "")
  .replace(/\/\#$/, "")
  .replace(/\/\+$/, "")
  .replace(/\/$/, "");
const socOutputCommandTopic =
  (process.env.SOC_OUTPUT_COMMAND_TOPIC || `${inferredTopicBase}/switch/soc_controlled_output/command`).trim();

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
  total_voltage: null,
  current: null,
  state_of_charge: null,
  charging_allowed: null,
  discharging_allowed: null,
  active_balancer: null,
  inverter_on: null,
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
    bmsData[field] = numberValue;
  }
}

function setBooleanField(field, value) {
  const boolValue = toBoolOrNull(value);
  if (boolValue !== null) {
    bmsData[field] = boolValue;
  }
}

function updateBmsFromTopic(topic, parsedPayload) {
  const normalizedTopic = topic.toLowerCase();
  const textPayload = typeof parsedPayload === "string" ? parsedPayload : JSON.stringify(parsedPayload);

  bmsData.timestamp = new Date().toISOString();
  bmsData.source_topic = topic;
  bmsData.status = "success";
  bmsData.raw_topics[topic] = {
    timestamp: bmsData.timestamp,
    payload: parsedPayload
  };

  if (normalizedTopic.includes("total_voltage") || normalizedTopic.includes("bms_voltage")) {
    setNumericField("total_voltage", parsedPayload);
  }

  if (normalizedTopic.includes("state_of_charge") || normalizedTopic.includes("/soc") || normalizedTopic.includes("_soc")) {
    setNumericField("state_of_charge", parsedPayload);
  }

  // Only map main pack current from explicit BMS current topics.
  if (normalizedTopic.includes("bms_current") || normalizedTopic.includes("/current/state")) {
    if (!normalizedTopic.includes("balancing_current")) {
      setNumericField("current", parsedPayload);
    }
  }

  // Keep this fallback after specific checks; ignore balancing current here too.
  if ((normalizedTopic.includes("/current") || normalizedTopic.includes("_current")) && !normalizedTopic.includes("balancing_current")) {
    setNumericField("current", parsedPayload);
  }

  if (normalizedTopic.includes("charging_allowed")) {
    setBooleanField("charging_allowed", parsedPayload);
  }

  if (normalizedTopic.includes("discharging_allowed")) {
    setBooleanField("discharging_allowed", parsedPayload);
  }

  if (normalizedTopic.includes("active_balancer") || normalizedTopic.includes("/balancer")) {
    setBooleanField("active_balancer", parsedPayload);
  }

  if (normalizedTopic.includes("soc_controlled_output") || normalizedTopic.includes("inverter")) {
    setBooleanField("inverter_on", parsedPayload);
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
  }

  // Keep reference for debugging/visibility when payload is plain text.
  if (typeof parsedPayload === "string" && textPayload.length > 0) {
    bmsData.raw_topics[topic].payload = parsedPayload;
  }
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
  client.subscribe(topicFilter, (err) => {
    if (err) {
      console.error("Failed to subscribe:", err.message);
      return;
    }
    console.log(`Subscribed to topic filter: ${topicFilter}`);
  });
});

client.on("message", (topic, message) => {
  const raw = message.toString();
  let parsedPayload;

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
  res.json({
    ...latestData,
    bms: {
      total_voltage: bmsData.total_voltage,
      current: bmsData.current,
      state_of_charge: bmsData.state_of_charge,
      charging_allowed: bmsData.charging_allowed,
      discharging_allowed: bmsData.discharging_allowed,
      active_balancer: bmsData.active_balancer,
      inverter_on: bmsData.inverter_on
    }
  });
});

app.get("/api/bms", (req, res) => {
  res.json(bmsData);
});

app.get("/bms/relay-data", (req, res) => {
  res.json({
    soc: bmsData.state_of_charge,
    soc_controlled_output: bmsData.inverter_on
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

  return client.publish(socOutputCommandTopic, payload, { qos: 1, retain: false }, (err) => {
    if (err) {
      return res.status(500).json({
        status: "error",
        message: "Failed to publish toggle command",
        details: err.message
      });
    }

    bmsData.inverter_on = targetState;

    return res.json({
      status: "success",
      soc_output: targetState,
      payload,
      topic: socOutputCommandTopic
    });
  });
});

app.get("/api/health", (req, res) => {
  res.json({
    status: "ok",
    mqttConnected: client.connected,
    topic: topicFilter,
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
