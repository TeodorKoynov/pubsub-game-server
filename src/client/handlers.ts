import type { ConfirmChannel } from "amqplib";
import type { ArmyMove, RecognitionOfWar } from "../internal/gamelogic/gamedata.js";
import type { GameState, PlayingState } from "../internal/gamelogic/gamestate.js";
import { handleMove, MoveOutcome } from "../internal/gamelogic/move.js";
import { handlePause } from "../internal/gamelogic/pause.js";
import { handleWar, WarOutcome } from "../internal/gamelogic/war.js";
import { AckType } from "../internal/pubsub/consume.js";
import { publishJSON } from "../internal/pubsub/publish.js";
import { ExchangePerilTopic, WarRecognitionsPrefix } from "../internal/routing/routing.js";
import { publishGameLog } from "./index.js";

export function handlerPause(gs: GameState): (ps: PlayingState) => AckType {
  return (ps: PlayingState) => {
    handlePause(gs, ps);
    process.stdout.write("> ");
    return AckType.Ack;
  };
}

export function handlerMove(
  gs: GameState,
  publishCh: ConfirmChannel,
): (move: ArmyMove) => Promise<AckType> {
  return async (move: ArmyMove) => {
    const outcome = handleMove(gs, move);
    process.stdout.write("> ");

    if (outcome === MoveOutcome.Safe) {
      return AckType.Ack;
    }

    if (outcome === MoveOutcome.MakeWar) {
      const warMessage: RecognitionOfWar = {
        attacker: move.player,
        defender: gs.getPlayerSnap(),
      };
      const routingKey = `${WarRecognitionsPrefix}.${gs.getUsername()}`;
      try {
        await publishJSON(publishCh, ExchangePerilTopic, routingKey, warMessage);
        return AckType.Ack;
      } catch (err) {
        console.error("Failed to publish war message:", err);
        return AckType.NackRequeue;
      }
    }

    return AckType.NackDiscard;
  };
}

export function handlerWar(
  gs: GameState,
  publishCh: ConfirmChannel,
): (rw: RecognitionOfWar) => Promise<AckType> {
  return async (rw: RecognitionOfWar) => {
    const resolution = handleWar(gs, rw);
    process.stdout.write("> ");

    switch (resolution.result) {
      case WarOutcome.NotInvolved:
        return AckType.NackRequeue;
      case WarOutcome.NoUnits:
        return AckType.NackDiscard;
      case WarOutcome.OpponentWon:
        try {
          await publishGameLog(
            publishCh,
            gs.getUsername(),
            `${resolution.winner} won a war against ${resolution.loser}`,
          );
          return AckType.Ack;
        } catch (err) {
          console.error("Failed to publish game log:", err);
          return AckType.NackRequeue;
        }
      case WarOutcome.YouWon:
        try {
          await publishGameLog(
            publishCh,
            gs.getUsername(),
            `${resolution.winner} won a war against ${resolution.loser}`,
          );
          return AckType.Ack;
        } catch (err) {
          console.error("Failed to publish game log:", err);
          return AckType.NackRequeue;
        }
      case WarOutcome.Draw:
        try {
          await publishGameLog(
            publishCh,
            gs.getUsername(),
            `A war between ${resolution.attacker} and ${resolution.defender} resulted in a draw`,
          );
          return AckType.Ack;
        } catch (err) {
          console.error("Failed to publish game log:", err);
          return AckType.NackRequeue;
        }
      default:
        console.error("Unknown war outcome:", resolution);
        return AckType.NackDiscard;
    }
  };
}
