import amqp, { type ConfirmChannel } from "amqplib";
import { clientWelcome, commandStatus, printClientHelp, printQuit, getInput, getMaliciousLog } from "../internal/gamelogic/gamelogic.js";
import { GameState } from "../internal/gamelogic/gamestate.js";
import { commandSpawn } from "../internal/gamelogic/spawn.js";
import { commandMove } from "../internal/gamelogic/move.js";
import type { GameLog } from "../internal/gamelogic/logs.js";
import { subscribeJSON } from "../internal/pubsub/consume.js";
import { publishJSON, publishMsgPack } from "../internal/pubsub/publish.js";
import { ExchangePerilDirect, ExchangePerilTopic, PauseKey, ArmyMovesPrefix, WarRecognitionsPrefix, GameLogSlug } from "../internal/routing/routing.js";
import { handlerPause, handlerMove, handlerWar } from "./handlers.js";

export function publishGameLog(
  ch: ConfirmChannel,
  username: string,
  message: string,
): Promise<void> {
  const gameLog: GameLog = {
    username,
    message,
    currentTime: new Date(),
  };
  const routingKey = `${GameLogSlug}.${username}`;
  return publishMsgPack(ch, ExchangePerilTopic, routingKey, gameLog);
}

async function main() {
  console.log("Starting Peril client...");

  const rabbitConnString = "amqp://guest:guest@localhost:5672/";
  const conn = await amqp.connect(rabbitConnString);
  console.log("Peril game client connected to RabbitMQ!");

  const username = await clientWelcome();
  const queueName = `${PauseKey}.${username}`;

  const gs = new GameState(username);

  const publishCh = await conn.createConfirmChannel();

  await subscribeJSON(
    conn,
    ExchangePerilDirect,
    queueName,
    PauseKey,
    "transient",
    handlerPause(gs),
  );

  console.log(`Subscribed to pause messages`);

  const movesQueueName = `${ArmyMovesPrefix}.${username}`;
  await subscribeJSON(
    conn,
    ExchangePerilTopic,
    movesQueueName,
    `${ArmyMovesPrefix}.*`,
    "transient",
    handlerMove(gs, publishCh),
  );

  console.log(`Subscribed to army moves`);

  await subscribeJSON(
    conn,
    ExchangePerilTopic,
    WarRecognitionsPrefix,
    `${WarRecognitionsPrefix}.*`,
    "durable",
    handlerWar(gs, publishCh),
  );

  console.log(`Subscribed to war declarations`);

  ["SIGINT", "SIGTERM"].forEach((signal) =>
    process.on(signal, async () => {
      try {
        await conn.close();
        console.log("RabbitMQ connection closed.");
      } catch (err) {
        console.error("Error closing RabbitMQ connection:", err);
      } finally {
        process.exit(0);
      }
    }),
  );

  while (true) {
    const words = await getInput();
    if (words.length === 0) continue;

    const command = words[0];

    if (command === "spawn") {
      try {
        commandSpawn(gs, words);
      } catch (err) {
        console.error(err);
      }
    } else if (command === "move") {
      try {
        const move = commandMove(gs, words);
        const routingKey = `${ArmyMovesPrefix}.${username}`;
        await publishJSON(publishCh, ExchangePerilTopic, routingKey, move);
        console.log(`Move published successfully`);
      } catch (err) {
        console.error(err);
      }
    } else if (command === "status") {
      await commandStatus(gs);
    } else if (command === "help") {
      printClientHelp();
    } else if (command === "spam") {
      if (words.length < 2) {
        console.log("Usage: spam <count>");
        continue;
      }
      const count = parseInt(words[1], 10);
      if (isNaN(count)) {
        console.log("Invalid count");
        continue;
      }
      for (let i = 0; i < count; i++) {
        const msg = getMaliciousLog();
        await publishGameLog(publishCh, username, msg);
      }
      console.log(`Published ${count} malicious logs`);
    } else if (command === "quit") {
      printQuit();
      break;
    } else {
      console.log("Unknown command");
    }
  }

  await conn.close();
}

main().catch((err) => {
  console.error("Fatal error:", err);
  process.exit(1);
});