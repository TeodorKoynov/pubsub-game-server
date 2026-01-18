import amqp from "amqplib";
import { publishJSON } from "../internal/pubsub/publish.js";
import { ExchangePerilDirect, PauseKey } from "../internal/routing/routing.js";

async function main() {
  const rabbitConnString = "amqp://guest:guest@localhost:5672/";
  const channelModel = await amqp.connect(rabbitConnString);
  console.log("Peril game server connected to RabbitMQ!");

  ["SIGINT", "SIGTERM"].forEach((signal) =>
      process.on(signal, async () => {
        try {
          await channelModel.close();
          console.log("RabbitMQ connection closed.");
        } catch (err) {
          console.error("Error closing RabbitMQ connection:", err);
        } finally {
          process.exit(0);
        }
      }),
  );

    const publishCh = await channelModel.createConfirmChannel();

    try {
        await publishJSON(publishCh, ExchangePerilDirect, PauseKey, {
            isPaused: true,
        });
    } catch (err) {
        console.error("Error publishing message:", err);
    }
}

main().catch((err) => {
  console.error("Fatal error:", err);
  process.exit(1);
});
