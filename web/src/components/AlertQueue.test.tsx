import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import type { Alert } from "@/lib/types";

import { AlertQueue } from "./AlertQueue";

const base: Alert = {
  verdict_id: "verdict-1",
  rule_id: "rule-1",
  rule_version: 1,
  entity_id: "d1",
  event_id: "e1",
  severity: "high",
  decision: "needs_review",
  confidence: 0.0,
  reasons: ["llm_error: response is not a JSON object"],
  status: "new",
  created_at: null,
};

describe("AlertQueue", () => {
  it("alert needs_review hiện badge llm_error", () => {
    render(<AlertQueue alerts={[base]} />);

    expect(screen.getByText("llm_error")).toBeInTheDocument();
  });

  it("alert confirm không có badge llm_error", () => {
    render(<AlertQueue alerts={[{ ...base, decision: "confirm", reasons: ["3 lần/10 phút"] }]} />);

    expect(screen.queryByText("llm_error")).not.toBeInTheDocument();
    expect(screen.getByText("confirm")).toBeInTheDocument();
  });
});
