require("dotenv").config();
const express = require("express");
const cors = require("cors");
const mqtt = require("mqtt");
const path = require("path");

const app = express();
app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

const PORT = Number.parseInt(process.env.PORT || "3000", 10);
const configuredTopicFilter = (process.env.MQTT_TOPIC || "#").trim();
const topicFilter = configuredTopicFilter.endsWith("/") ? `${configuredTopicFilter}#` : configuredTopicFilter;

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

  // Keep this check after state_of_charge so SOC topics are not treated as current.
  if (normalizedTopic.includes("/current") || normalizedTopic.includes("_current") || normalizedTopic.includes("bms_current")) {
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

const brokerUrl = process.env.HIVEMQ_URL;
const mqttOptions = {
  username: process.env.HIVEMQ_USERNAME,
  password: process.env.HIVEMQ_PASSWORD,
  rejectUnauthorized: true
};

if (!brokerUrl || !mqttOptions.username || !mqttOptions.password) {
  console.error("Missing required environment variables. Check HIVEMQ_URL, HIVEMQ_USERNAME, and HIVEMQ_PASSWORD.");
  process.exit(1);
}

const client = mqtt.connect(brokerUrl, mqttOptions);

client.on("connect", () => {
  console.log("Connected to HiveMQ Cloud broker.");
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
  console.log("Reconnecting to HiveMQ...");
});

client.on("close", () => {
  console.log("MQTT connection closed.");
});

client.on("error", (err) => {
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

app.get("/api/health", (req, res) => {
  res.json({
    status: "ok",
    mqttConnected: client.connected,
    topic: topicFilter,
    timestamp: new Date().toISOString()
  });
});

app.get("/", (req, res) => {
  res.sendFile(path.join(__dirname, "public", "index.html"));
});

app.listen(PORT, () => {
  console.log(`Bridge API listening on port ${PORT}`);
});
