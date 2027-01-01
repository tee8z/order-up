import { expediterStatus } from "./shared/expediter-status";
import { readExpediterStatus } from "./server/expediter-status";
import { registerExpediter } from "./server/expediter";
import { personalAssistant } from "./shared/personal-assistant";
import { handlePersonalAssistant } from "./server/personal-assistant";
import type { PluginServerContext } from "@getpaseo/plugin/server";
import { orderUpDelivery } from "./shared/delivery";
import { deliveryTimes } from "./server/delivery";
import { kitchenRpc } from "./shared/contracts";
import { request } from "./server/bridge";
import { orderUpSnapshot, orderUpDiscuss, orderUpIntake } from "./shared/decisions";
import { decisionBoard, decisionTurnEnded, discuss, bringFinding } from "./server/decisions";
import { addDecisionInstructions } from "./server/decision-chat";
import { orderUpBoard, orderUpFileAgent, orderUpWorkstream } from "./shared/workstreams";
import { fileAgent, orderUpBoardState, orderUpFlowMap, orderUpWorkstreamHistory } from "./server/workstreams";
import { orderUpFlow } from "./shared/flow";
import { orderChangeRpc, orderDetailRpc } from "./shared/orders";
import { orderChange, orderDetailOf } from "./server/orders";
import { orderUpBuilderBoard, orderUpBuilderStream } from "./shared/builder-board";
import { builderBoardStream, builderBoardSummary } from "./server/builder-board";
import { orderUpHealth } from "./shared/health";
import { builderHealthHandler } from "./server/health";
import { orderUpLandQueue } from "./shared/land-queue";
import { landQueueHandler } from "./server/land-queue";
import { orderUpTestsHealth } from "./shared/test-health";
import { testHealthHandler } from "./server/test-health";
import { orderUpHostInfo } from "./shared/host";
import { hostInfoHandler } from "./server/host";
import {
  orderUpFleetAnalytics,
  orderUpFleetDelivery,
  orderUpFleetDigest,
  orderUpFleetStream,
} from "./shared/fleet";
import {
  fleetAnalyticsHandler,
  fleetDeliveryHandler,
  fleetDigestHandler,
  fleetStreamHandler,
} from "./server/fleet";
import { orderUpAutonomy } from "./shared/autonomy";
import {
  orderUpConsolidationBrief,
  orderUpEvalCatalog,
  orderUpEvalPreflight,
  orderUpEvalRunDetail,
  orderUpEvalRuns,
  orderUpLaunchEval,
  orderUpLessons,
  orderUpModelsPerformance,
  orderUpProviderConnections,
  orderUpProviderOnboardingCancel,
  orderUpProviderOnboardingGet,
  orderUpProviderOnboardingStart,
  orderUpProviderOnboardingSubmit,
  orderUpProviderVerify,
  orderUpProviders,
  orderUpRuns,
  orderUpSchedule,
} from "./shared/ops-api";
import {
  consolidationBriefHandler,
  evalCatalogHandler,
  evalPreflightHandler,
  evalRunDetailHandler,
  evalRunsHandler,
  fastRunsHandler,
  launchEvalHandler,
  lessonsHandler,
  modelsPerformanceHandler,
  providerConnectionsHandler,
  providerOnboardingCancelHandler,
  providerOnboardingGetHandler,
  providerOnboardingStartHandler,
  providerOnboardingSubmitHandler,
  providerVerifyHandler,
  providersSnapshotHandler,
  scheduleSnapshotHandler,
  verifiedAutonomyHandler,
} from "./server/ops-api";
import { registerPaseoThreads } from "./server/paseo-threads";
import { registerBundledUsageSources } from "./server/usage/index";
import {
  orderUpCatchupCheck,
  orderUpCatchupState,
  orderUpCatchupUncheck,
} from "./shared/catchup";
import {
  catchupCheckHandler,
  catchupStateHandler,
  catchupTurnEnded,
  catchupUncheckHandler,
} from "./server/catchup";
export default function contribute(server: PluginServerContext) {
  registerExpediter(server);
  server.handle(personalAssistant, (input, context) => handlePersonalAssistant(input, context));
  server.handle(expediterStatus, () => readExpediterStatus());
  server.handle(kitchenRpc, request);
  server.handle(orderUpDelivery, deliveryTimes);
  server.handle(orderUpSnapshot, decisionBoard);
  server.handle(orderUpBoard, orderUpBoardState);
  server.handle(orderUpWorkstream, orderUpWorkstreamHistory);
  server.handle(orderUpFlow, orderUpFlowMap);
  server.handle(orderDetailRpc, orderDetailOf);
  server.handle(orderChangeRpc, orderChange);
  server.handle(orderUpFileAgent, fileAgent);
  server.handle(orderUpDiscuss, discuss);
  server.handle(orderUpIntake, bringFinding);
  server.handle(orderUpBuilderBoard, builderBoardSummary);
  server.handle(orderUpBuilderStream, builderBoardStream);
  server.handle(orderUpHealth, builderHealthHandler);
  server.handle(orderUpLandQueue, landQueueHandler);
  server.handle(orderUpTestsHealth, testHealthHandler);
  server.handle(orderUpHostInfo, hostInfoHandler);
  server.handle(orderUpFleetDigest, fleetDigestHandler);
  server.handle(orderUpFleetDelivery, fleetDeliveryHandler);
  server.handle(orderUpFleetAnalytics, fleetAnalyticsHandler);
  server.handle(orderUpFleetStream, fleetStreamHandler);
  server.handle(orderUpEvalCatalog, evalCatalogHandler);
  server.handle(orderUpEvalPreflight, evalPreflightHandler);
  server.handle(orderUpEvalRuns, evalRunsHandler);
  server.handle(orderUpEvalRunDetail, evalRunDetailHandler);
  server.handle(orderUpLaunchEval, launchEvalHandler);
  server.handle(orderUpAutonomy, verifiedAutonomyHandler);
  server.handle(orderUpModelsPerformance, modelsPerformanceHandler);
  server.handle(orderUpSchedule, scheduleSnapshotHandler);
  server.handle(orderUpRuns, fastRunsHandler);
  server.handle(orderUpProviders, providersSnapshotHandler);
  server.handle(orderUpProviderConnections, providerConnectionsHandler);
  server.handle(orderUpProviderVerify, providerVerifyHandler);
  server.handle(orderUpProviderOnboardingStart, providerOnboardingStartHandler);
  server.handle(orderUpProviderOnboardingGet, providerOnboardingGetHandler);
  server.handle(orderUpProviderOnboardingSubmit, providerOnboardingSubmitHandler);
  server.handle(orderUpProviderOnboardingCancel, providerOnboardingCancelHandler);
  server.handle(orderUpLessons, lessonsHandler);
  server.handle(orderUpConsolidationBrief, consolidationBriefHandler);
  server.handle(orderUpCatchupState, catchupStateHandler);
  server.handle(orderUpCatchupCheck, catchupCheckHandler);
  server.handle(orderUpCatchupUncheck, catchupUncheckHandler);
  registerBundledUsageSources(server);
  const stopDecisionInstructions = server.addHook("agent.open.before", addDecisionInstructions);
  const stopRecordingDecisionTurns = server.addHook("agent.turn.after", decisionTurnEnded);
  const stopCatchupReceipts = server.addHook("agent.turn.after", catchupTurnEnded);
  const stopPaseoThreads = registerPaseoThreads(server);
  return () => {
    stopDecisionInstructions();
    stopRecordingDecisionTurns();
    stopCatchupReceipts();
    stopPaseoThreads();
  };
}
