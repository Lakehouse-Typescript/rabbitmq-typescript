import { MqttProtocolError } from "../../error-definitions.js";

export function mqttTopicToRoutingKey(topicName: string): string {
  validateMqttTopicName(topicName);
  return topicName.replaceAll("/", ".");
}

export function mqttFilterToRoutingKey(topicFilter: string): string {
  if (topicFilter.length === 0) {
    throw new MqttProtocolError("MQTT topic filter must not be empty");
  }
  const levels = topicFilter.split("/");
  for (let index = 0; index < levels.length; index += 1) {
    const level = levels[index]!;
    if ((level.includes("+") && level !== "+") || (level.includes("#") && level !== "#")) {
      throw new MqttProtocolError("MQTT wildcards must occupy an entire topic level");
    }
    if (level === "#" && index !== levels.length - 1) {
      throw new MqttProtocolError("MQTT multi-level wildcard must be the final topic level");
    }
  }
  return topicFilter.replaceAll("/", ".").replaceAll("+", "*");
}

export function routingKeyToMqttTopic(routingKey: string): string {
  return routingKey.replaceAll(".", "/");
}

export function validateMqttTopicName(topicName: string): void {
  if (topicName.length === 0) {
    throw new MqttProtocolError("MQTT topic name must not be empty");
  }
  if (topicName.includes("+") || topicName.includes("#")) {
    throw new MqttProtocolError("MQTT topic name must not contain wildcard characters");
  }
}

export function matchesMqttTopicFilter(topicFilter: string, topicName: string): boolean {
  try {
    validateMqttTopicName(topicName);
    mqttFilterToRoutingKey(topicFilter);
  } catch {
    return false;
  }
  const filterLevels = topicFilter.split("/");
  const topicLevels = topicName.split("/");
  if (topicName.startsWith("$") && (filterLevels[0] === "#" || filterLevels[0] === "+")) {
    return false;
  }
  for (let index = 0; index < filterLevels.length; index += 1) {
    const filterLevel = filterLevels[index]!;
    if (filterLevel === "#") return true;
    const topicLevel = topicLevels[index];
    if (topicLevel === undefined) return false;
    if (filterLevel !== "+" && filterLevel !== topicLevel) return false;
  }
  return filterLevels.length === topicLevels.length;
}
