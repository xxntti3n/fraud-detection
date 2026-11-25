import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import { RuleForm } from "./RuleForm";

describe("RuleForm", () => {
  it("submit luôn gửi mode=shadow dù form chọn enforce", async () => {
    const onSubmit = vi.fn().mockResolvedValue(undefined);
    const user = userEvent.setup();
    render(<RuleForm entities={["driver"]} onPreview={vi.fn()} onSubmit={onSubmit} />);

    await user.type(screen.getByLabelText("Tên rule"), "3 lần/10 phút");
    await user.selectOptions(screen.getByLabelText("Chế độ"), "enforce");
    await user.click(screen.getByRole("button", { name: "Tạo rule" }));

    expect(onSubmit).toHaveBeenCalledTimes(1);
    // control/api/rules.py: rule mới luôn shadow; enforce là bước riêng sau khi xem hit.
    expect(onSubmit.mock.calls[0]?.[0]).toMatchObject({
      rule_name: "3 lần/10 phút",
      mode: "shadow",
    });
  });
});
