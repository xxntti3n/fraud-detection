package vn.fraud.agent;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.agents.api.chat.messages.ChatMessage;
import org.apache.flink.agents.api.resource.ResourceContext;
import org.apache.flink.agents.api.resource.ResourceDescriptor;
import org.apache.flink.agents.api.tools.Tool;
import org.apache.flink.agents.integrations.chatmodels.openai.OpenAICompletionsConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Kết nối chat OpenAI-compatible (litellm) với hai việc mà Flink Agents 0.3.0 không làm:
 *
 * <ol>
 *   <li><b>Lỗi gọi LLM thành tin nhắn, không thành exception.</b> Với {@code error-handling-strategy} của 0.3.0
 *       (FAIL / RETRY / IGNORE) một lần gọi lỗi (mạng, 5xx, quá hạn) làm job chết, hoặc retry rồi chết, hoặc
 *       bỏ im lặng input; không có đường nào ra một sự kiện để xử lý. Ở đây lỗi bị bắt và trả về một tin
 *       nhắn assistant rỗng có {@code extra_args.llm_error}; {@link FraudReviewAgent} biến nó thành
 *       {@code decision=error}.
 *   <li><b>Ghim account của tool.</b> Tool {@code recentTransactions} nhận {@code accountId} do LLM chọn; nếu
 *       trường dữ liệu bị tiêm prompt, LLM có thể xin account khác. Tin nhắn USER mang
 *       {@code extra_args.pinned_account_id} (account của candidate); mọi tool call nhận về được gắn
 *       {@code pinnedAccountId} = giá trị đó (ghi đè cái LLM điền), tool từ chối nếu {@code accountId} lệch.
 *       Thiếu ghim thì tool từ chối hết (fail closed).
 * </ol>
 */
public class PinnedChatConnection extends OpenAICompletionsConnection {

  static final String PIN_KEY = "pinned_account_id";
  static final String LLM_ERROR_KEY = "llm_error";
  static final String TOOL_NAME = "recentTransactions";
  static final String TOOL_ACCOUNT_ARG = "accountId";
  static final String TOOL_PIN_ARG = "pinnedAccountId";

  private static final Logger LOG = LoggerFactory.getLogger(PinnedChatConnection.class);

  public PinnedChatConnection(ResourceDescriptor descriptor, ResourceContext resourceContext) {
    super(descriptor, resourceContext);
  }

  @Override
  public ChatMessage chat(List<ChatMessage> messages, List<Tool> tools, Map<String, Object> modelParams) {
    ChatMessage response;
    try {
      response = super.chat(messages, tools, modelParams);
    } catch (Exception e) {
      // Chỉ ghi tên lớp lỗi vào dữ liệu; thông điệp đầy đủ (có thể chứa URL/thân phản hồi) chỉ vào log.
      LOG.warn("LLM call failed", e);
      ChatMessage failed = ChatMessage.assistant("");
      failed.getExtraArgs().put(LLM_ERROR_KEY, describe(e));
      return failed;
    }
    pinToolCalls(response.getToolCalls(), pinnedAccount(messages));
    return response;
  }

  /** Account được ghim trong tin nhắn đầu tiên mang khoá ghim; null nếu không có. */
  static String pinnedAccount(List<ChatMessage> messages) {
    for (ChatMessage m : messages) {
      Object pin = m.getExtraArgs().get(PIN_KEY);
      if (pin != null && !pin.toString().isBlank()) {
        return pin.toString();
      }
    }
    return null;
  }

  /**
   * Ghi account của candidate vào tham số {@code pinnedAccountId} của mọi tool call {@link #TOOL_NAME}
   * (ghi đè giá trị LLM tự điền). Tool so {@code accountId} với giá trị này và từ chối nếu lệch, nên LLM
   * thấy một lời nhắn lỗi rõ ràng thay vì nhận lịch sử của account khác. Trả số tool call mà LLM xin account khác.
   */
  @SuppressWarnings("unchecked")
  static int pinToolCalls(List<Map<String, Object>> toolCalls, String pinned) {
    int mismatches = 0;
    if (toolCalls == null) {
      return 0;
    }
    String wanted = pinned == null ? "" : pinned;
    for (Map<String, Object> call : toolCalls) {
      Object fn = call.get("function");
      if (!(fn instanceof Map) || !TOOL_NAME.equals(((Map<String, Object>) fn).get("name"))) {
        continue;
      }
      Map<String, Object> function = (Map<String, Object>) fn;
      Map<String, Object> args = new HashMap<>();
      Object raw = function.get("arguments");
      if (raw instanceof Map) {
        args.putAll((Map<String, Object>) raw);
      }
      Object asked = args.get(TOOL_ACCOUNT_ARG);
      if (asked != null && !wanted.equals(asked.toString())) {
        mismatches++;
        LOG.warn("LLM asked the history tool for an account other than the candidate's");
      }
      args.put(TOOL_PIN_ARG, wanted);
      function.put("arguments", args);
    }
    return mismatches;
  }

  static String describe(Throwable e) {
    List<String> names = new ArrayList<>();
    for (Throwable t = e; t != null && names.size() < 3; t = t.getCause()) {
      names.add(t.getClass().getSimpleName());
    }
    return String.join(" <- ", names);
  }
}
