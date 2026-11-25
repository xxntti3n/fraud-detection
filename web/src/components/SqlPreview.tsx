export function SqlPreview({ sql }: { sql: string }) {
  return (
    <section>
      <h2>SQL sẽ chạy</h2>
      <pre data-testid="sql-preview" className="sql-preview">{sql}</pre>
    </section>
  );
}
