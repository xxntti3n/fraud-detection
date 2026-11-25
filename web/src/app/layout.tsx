import type { Metadata } from "next";
import Link from "next/link";

import { TokenGate } from "@/components/TokenGate";

import "./globals.css";

export const metadata: Metadata = {
  title: "Fraud Detection",
  description: "Rule engine + LLM triage trên Flink, Fluss, Iceberg",
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="vi">
      <body>
        <header className="nav">
          <strong>Fraud Detection</strong>
          <Link href="/traffic">Traffic</Link>
          <Link href="/rules">Rules</Link>
          <Link href="/alerts">Alerts</Link>
        </header>
        <main>
          <TokenGate>{children}</TokenGate>
        </main>
      </body>
    </html>
  );
}
