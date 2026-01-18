import amqp, { type Channel, type ConsumeMessage } from "amqplib";

export type SimpleQueueType = "durable" | "transient";

export enum AckType {
  Ack,
  NackDiscard,
  NackRequeue,
}

export async function subscribeJSON<T>(
  conn: amqp.ChannelModel,
  exchange: string,
  queueName: string,
  key: string,
  queueType: SimpleQueueType,
  handler: (data: T) => Promise<AckType> | AckType,
): Promise<void> {
  const [ch, queue] = await declareAndBind(conn, exchange, queueName, key, queueType);

  await ch.consume(queue.queue, async function (msg: amqp.ConsumeMessage | null) {
    if (!msg) return;

    let data: T;
    try {
      data = JSON.parse(msg.content.toString());
    } catch (err) {
      console.error("Could not unmarshal message:", err);
      ch.nack(msg, false, false);
      console.log("NackDiscard: failed to parse message");
      return;
    }

    const ackType = await handler(data);

    switch (ackType) {
      case AckType.Ack:
        ch.ack(msg);
        console.log("Ack: message acknowledged");
        break;
      case AckType.NackRequeue:
        ch.nack(msg, false, true);
        console.log("NackRequeue: message requeued");
        break;
      case AckType.NackDiscard:
        ch.nack(msg, false, false);
        console.log("NackDiscard: message discarded");
        break;
    }
  });
}

export async function declareAndBind(
  conn: amqp.ChannelModel,
  exchange: string,
  queueName: string,
  key: string,
  queueType: SimpleQueueType,
): Promise<[Channel, amqp.Replies.AssertQueue]> {
  const ch = await conn.createChannel();

  const queue = await ch.assertQueue(queueName, {
    durable: queueType === "durable",
    autoDelete: queueType === "transient",
    exclusive: queueType === "transient",
    arguments: {
      "x-dead-letter-exchange": "peril_dlx",
    },
  });

  await ch.bindQueue(queueName, exchange, key);

  return [ch, queue];
}