package vn.fraud.agent;

import java.time.Instant;
import java.util.List;
import org.apache.flink.agents.api.Event;
import org.apache.flink.agents.api.InputEvent;
import org.apache.flink.agents.api.OutputEvent;
import org.apache.flink.agents.api.agents.Agent;
import org.apache.flink.agents.api.annotation.Action;
import org.apache.flink.agents.api.annotation.ChatModelSetup;
import org.apache.flink.agents.api.chat.messages.ChatMessage;
import org.apache.flink.agents.api.chat.messages.MessageRole;
import org.apache.flink.agents.api.context.RunnerContext;
import org.apache.flink.agents.api.event.ChatRequestEvent;
import org.apache.flink.agents.api.event.ChatResponseEvent;
import org.apache.flink.agents.api.resource.ResourceDescriptor;
import org.apache.flink.agents.api.resource.ResourceName;
import org.apache.flink.types.Row;

/**
 * Agent kết luận một candidate: gửi dữ kiện cho chat model (qua litellm), model được phép gọi tool
 * {@code recentTransactions} (chỉ đọc) rồi trả JSON. Lời model đi qua {@link Verdict#parse} trong code của
 * mình thay vì {@code output_schema} của ReActAgent: với ReActAgent, JSON hỏng làm job lỗi (FAIL) hoặc
 * bỏ im lặng (IGNORE), còn ta cần một dòng {@code decision=error}.
 *
 * <p>Agent không tự quyết định cảnh báo; ngưỡng nằm ở Task 7.
 */
public class FraudReviewAgent extends Agent {

  static final String MODEL = "fraudChatModel";
  static final String CONNECTION = "litellmConnection";

  private static final String SYSTEM_PROMPT =
      "You review one suspicious-transaction candidate produced by cheap rules. The rules can be wrong. "
          + "Use only the facts given and the recentTransactions tool; never invent facts. "
          + "Reply with ONE JSON object and nothing else: "
          + "{\"decision\":\"fraud\"|\"legit\",\"confidence\":<number 0..1>,\"reasons\":[<short strings>]}.";

  @ChatModelSetup
  public static ResourceDescriptor fraudChatModel() {
    return ResourceDescriptor.Builder.newBuilder(ResourceName.ChatModel.OPENAI_COMPLETIONS_SETUP)
        .addInitialArgument("connection", CONNECTION)
        .addInitialArgument("model", AgentJob.modelAlias())
        .addInitialArgument("temperature", AgentJob.temperature())
        .addInitialArgument("tools", List.of("recentTransactions"))
        .build();
  }

  @Action(listenEventTypes = {InputEvent.EVENT_TYPE})
  public static void review(Event event, RunnerContext ctx) throws Exception {
    Row candidate = (Row) InputEvent.fromEvent(event).getInput();
    ctx.getShortTermMemory().set("candidate_id", str(candidate, "candidate_id"));
    ctx.getShortTermMemory().set("account_id", str(candidate, "account_id"));
    ctx.sendEvent(
        new ChatRequestEvent(
            MODEL,
            List.of(
                new ChatMessage(MessageRole.SYSTEM, SYSTEM_PROMPT),
                new ChatMessage(MessageRole.USER, userPrompt(candidate)))));
  }

  @Action(listenEventTypes = {ChatResponseEvent.EVENT_TYPE})
  public static void conclude(Event event, RunnerContext ctx) throws Exception {
    String text = ChatResponseEvent.fromEvent(event).getResponse().getContent();
    Verdict verdict = Verdict.parse(text);
    String candidateId = (String) ctx.getShortTermMemory().get("candidate_id").getValue();
    String accountId = (String) ctx.getShortTermMemory().get("account_id").getValue();
    ctx.sendEvent(
        new OutputEvent(
            Row.of(
                candidateId,
                accountId,
                verdict.decision,
                verdict.confidence,
                verdict.reasons,
                AgentJob.modelAlias(),
                Instant.now())));
  }

  static String userPrompt(Row c) {
    return "candidate_id: " + str(c, "candidate_id")
        + "\nrule: " + str(c, "rule")
        + "\naccount_id: " + str(c, "account_id")
        + "\naccount_name: " + str(c, "account_name")
        + "\nevidence (JSON): " + str(c, "evidence")
        + "\ndetected_at: " + str(c, "detected_at");
  }

  private static String str(Row row, String field) {
    Object v = row.getField(field);
    return v == null ? "" : v.toString();
  }
}
