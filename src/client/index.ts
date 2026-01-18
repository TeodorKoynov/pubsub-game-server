import amqp from "amqplib";
import { clientWelcome, commandStatus, printClientHelp, printQuit, getInput } from "../internal/gamelogic/gamelogic.js";
import { GameState } from "../internal/gamelogic/gamestate.js";
import { commandSpawn } from "../internal/gamelogic/spawn.js";
import { commandMove } from "../internal/gamelogic/move.js";
import { declareAndBind } from "../internal/pubsub/consume.js";
import { ExchangePerilDirect, PauseKey } from "../internal/routing/routing.js";

async function main() {
  console.log("Starting Peril client...");

  const rabbitConnString = "amqp://guest:guest@localhost:5672/";
  const conn = await amqp.connect(rabbitConnString);
  console.log("Peril game client connected to RabbitMQ!");

  const username = await clientWelcome();
  const queueName = `${PauseKey}.${username}`;

  const [ch, queue] = await declareAndBind(
    conn,
    ExchangePerilDirect,
    queueName,
    PauseKey,
    "transient",
  );

  console.log(`Queue ${queue.queue} declared and bound successfully`);

  const gs = new GameState(username);

  ["SIGINT", "SIGTERM"].forEach((signal) =>
    process.on(signal, async () => {
      try {
        await ch.close();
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
        commandMove(gs, words);
        console.log("Move successful!");
      } catch (err) {
        console.error(err);
      }
    } else if (command === "status") {
      await commandStatus(gs);
    } else if (command === "help") {
      printClientHelp();
    } else if (command === "spam") {
      console.log("Spamming not allowed yet!");
    } else if (command === "quit") {
      printQuit();
      break;
    } else {
      console.log("Unknown command");
    }
  }

  await ch.close();
  await conn.close();
}

main().catch((err) => {
  console.error("Fatal error:", err);
  process.exit(1);
});