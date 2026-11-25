import "@testing-library/jest-dom/vitest";

import { cleanup } from "@testing-library/react";
import { afterEach } from "vitest";

// Vitest globals are off, nên RTL không tự đăng ký cleanup — gọi tay để mỗi test có DOM sạch.
afterEach(cleanup);
