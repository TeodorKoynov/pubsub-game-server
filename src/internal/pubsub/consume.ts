import amqp, { type Channel, type ConsumeMessage } from "amqplib";
import { decode } from "@msgpack/msgpack";

export type SimpleQueueType = "durable" | "transient";

export enum AckType {
  Ack,
  NackDiscard,
  NackRequeue,
}

export async function subscribe<T>(
  conn: amqp.ChannelModel,
  exchange: string,
  queueName: string,
  routingKey: string,
  simpleQueueType: SimpleQueueType,
  handler: (data: T) => Promise<AckType> | AckType,
  unmarshaller: (data: Buffer) => T,
): Promise<void> {
  const [ch, queue] = await declareAndBind(conn, exchange, queueName, routingKey, simpleQueueType);

  await ch.consume(queue.queue, async function (msg: amqp.ConsumeMessage | null) {
    if (!msg) return;

    let data: T;
    try {
      data = unmarshaller(msg.content);
    } catch (err) {
      console.error("Could not unmarshal message:", err);
      ch.nack(msg, false, false);
      return;
    }

    const ackType = await handler(data);

    switch (ackType) {
      case AckType.Ack:
        ch.ack(msg);
        break;
      case AckType.NackRequeue:
        ch.nack(msg, false, true);
        break;
      case AckType.NackDiscard:
        ch.nack(msg, false, false);
        break;
    }
  });
}

export async function subscribeJSON<T>(
  conn: amqp.ChannelModel,
  exchange: string,
  queueName: string,
  key: string,
  queueType: SimpleQueueType,
  handler: (data: T) => Promise<AckType> | AckType,
): Promise<void> {
  return subscribe(conn, exchange, queueName, key, queueType, handler, (data) =>
    JSON.parse(data.toString()) as T,
  );
}

export async function subscribeMsgPack<T>(
  conn: amqp.ChannelModel,
  exchange: string,
  queueName: string,
  key: string,
  queueType: SimpleQueueType,
  handler: (data: T) => Promise<AckType> | AckType,
): Promise<void> {
  return subscribe(conn, exchange, queueName, key, queueType, handler, (data) =>
    decode(data) as T,
  );
}

export async function declareAndBind(
  conn: amqp.ChannelModel,
  exchange: string,
  queueName: string,
  key: string,
  queueType: SimpleQueueType,
): Promise<[Channel, amqp.Replies.AssertQueue]> {
  const ch = await conn.createChannel();

  const queueOptions: amqp.Options.AssertQueue = {
    durable: queueType === "durable",
    autoDelete: queueType === "transient",
    exclusive: queueType === "transient",
  };

  if (queueType === "transient") {
    queueOptions.arguments = {
      "x-dead-letter-exchange": "peril_dlx",
    };
  }

  const queue = await ch.assertQueue(queueName, queueOptions);

  await ch.bindQueue(queueName, exchange, key);

  return [ch, queue];
}