package com.example.fraud.agent;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.agents.api.agents.Agent;
import org.apache.flink.agents.api.Event;
import org.apache.flink.agents.api.EventType;
import org.apache.flink.agents.api.InputEvent;
import org.apache.flink.agents.api.OutputEvent;
import org.apache.flink.agents.api.annotation.Action;
import org.apache.flink.agents.api.annotation.ChatModelSetup;
import org.apache.flink.agents.api.chat.messages.ChatMessage;
import org.apache.flink.agents.api.chat.messages.MessageRole;
import org.apache.flink.agents.api.context.RunnerContext;
import org.apache.flink.agents.api.event.ChatRequestEvent;
import org.apache.flink.agents.api.event.ChatResponseEvent;
import org.apache.flink.agents.api.resource.ResourceDescriptor;
import org.apache.flink.agents.api.resource.ResourceName;

/**
 * Agent đánh giá một candidate: gửi prompt cho chat model (LiteLLM qua OpenAI-compatible
 * connection) rồi đọc câu trả lời bằng {@link VerdictParser}. Agent không tự quyết định gì thêm;
 * thiếu dữ kiện thì trả {@code needs_review}.
 */
public class FraudAgent extends Agent {

  static final String MODEL = "litellmChatModel";
  static final String PROMPT_VERSION = "v1";

  private static final String SYSTEM_PROMPT =
      """
      Bạn là bộ đánh giá rủi ro cho một hệ thống phát hiện bất thường theo luật.
      Chỉ dựa vào dữ kiện được cung cấp; KHÔNG bịa thêm sự kiện, số liệu hay danh tính.
      Luật của hệ thống có thể sai: nếu dữ kiện chưa đủ để kết luận, chọn "needs_review".
      Chỉ trả về một object JSON đúng schema được yêu cầu, không thêm chữ nào khác.
      """;

  @ChatModelSetup
  public static ResourceDescriptor chatModel() {
    return ResourceDescriptor.Builder.newBuilder(ResourceName.ChatModel.OPENAI_COMPLETIONS_SETUP)
        .addInitialArgument("connection", AgentJob.CONNECTION)
        .addInitialArgument("model", AgentJob.modelName())
        .addInitialArgument("temperature", 0.0d)
        .build();
  }

  @Action(EventType.InputEvent)
  public static void processInput(Event event, RunnerContext ctx) throws Exception {
    Candidate candidate = (Candidate) ((InputEvent) event).getInput();
    ctx.getShortTermMemory().set("candidate", candidate);
    ctx.sendEvent(
        new ChatRequestEvent(
            MODEL,
            List.of(
                new ChatMessage(MessageRole.SYSTEM, SYSTEM_PROMPT),
                new ChatMessage(MessageRole.USER, candidate.promptText()))));
  }

  @Action(EventType.ChatResponseEvent)
  public static void processChatResponse(Event event, RunnerContext ctx) throws Exception {
    Candidate candidate =
        (Candidate) ctx.getShortTermMemory().get("candidate").getValue();
    String text = ((ChatResponseEvent) event).getResponse().getText();
    Verdict verdict = VerdictParser.parse(text, candidate.candidateId, PROMPT_VERSION);
    ctx.sendEvent(new OutputEvent(outputRow(candidate, verdict)));
  }

  /** Dòng ra khớp Schema của {@code verdicts} / bảng {@code alerts} (khớp theo tên cột). */
  static Map<String, Object> outputRow(Candidate candidate, Verdict verdict) {
    Map<String, Object> row = new LinkedHashMap<>();
    row.put("verdict_id", verdict.verdictId());
    row.put("candidate_id", verdict.candidateId());
    row.put("prompt_version", verdict.promptVersion());
    row.put("rule_id", candidate.ruleId);
    row.put("rule_version", candidate.ruleVersion);
    row.put("entity_id", candidate.entityId);
    row.put("event_id", candidate.eventId);
    row.put("severity", candidate.severity);
    row.put("decision", verdict.decision());
    row.put("reasons", VerdictParser.reasonsJson(verdict.reasons()));
    row.put("confidence", verdict.confidence());
    return row;
  }
}
