import Link from "next/link";

export default function Home() {
  return (
    <section className="card">
      <h1>Fraud Detection</h1>
      <p>
        Rule SQL chạy trên Flink, sự kiện giữ trong Iceberg, verdict của LLM hiện ở{" "}
        <Link href="/alerts">Alerts</Link>.
      </p>
      <ul>
        <li>
          <Link href="/traffic">Traffic</Link> — nhịp event/hit theo phút, trạng thái job Flink.
        </li>
        <li>
          <Link href="/rules">Rules</Link> — form sinh SQL, preview, publish/stop, lịch sử version.
        </li>
        <li>
          <Link href="/alerts">Alerts</Link> — hàng đợi verdict kèm chốt của người vận hành.
        </li>
      </ul>
    </section>
  );
}
