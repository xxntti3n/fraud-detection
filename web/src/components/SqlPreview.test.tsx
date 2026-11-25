import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { SqlPreview } from "./SqlPreview";

describe("SqlPreview", () => {
  it("hiển thị đúng câu SQL API trả về", () => {
    const sql =
      "CREATE TEMPORARY VIEW hits AS\n" +
      "SELECT entity_id\n" +
      "FROM TABLE(HOP(TABLE events, DESCRIPTOR(ts_event), INTERVAL '1' MINUTE, INTERVAL '10' MINUTE))\n" +
      "HAVING COUNT(*) >= 3";

    render(<SqlPreview sql={sql} />);

    expect(screen.getByTestId("sql-preview").textContent).toBe(sql);
  });
});
