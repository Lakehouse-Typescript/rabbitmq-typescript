import assert from "node:assert/strict";
import test from "node:test";
import { RabbitMqAuthenticationStore } from "../dist/broker/auth-store.js";

test("cleans up a user limit transition when the start acknowledgment is lost", async () => {
  const store = new RabbitMqAuthenticationStore({
    users: { operator: "operator-secret" },
    runtimeNodeId: "node-a",
  });
  let loseStartAcknowledgment = true;
  store.setCommandSubmitter(async (command) => {
    const result = await store.applyReplicatedCommand(Buffer.from(JSON.stringify({ version: 1, command })));
    if (command.type === "user.limit.lease.transition.start" && loseStartAcknowledgment) {
      loseStartAcknowledgment = false;
      throw new Error("start acknowledgment lost");
    }
    return result;
  });

  await assert.rejects(
    store.setUserLimit("operator", "max-connections", 1),
    /start acknowledgment lost/,
  );
  const nextTransition = await store.applyReplicatedCommand(Buffer.from(JSON.stringify({
    version: 1,
    command: {
      type: "user.limit.lease.transition.start",
      transition: { username: "operator", kind: "connection", transitionId: "next-transition" },
    },
  })));
  assert.equal(nextTransition, true);
});
