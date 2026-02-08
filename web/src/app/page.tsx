import styles from "./page.module.css";

export default function Home() {
  return (
    <div className={styles.page}>
      <main className={styles.main}>
        <div className={styles.intro}>
          <h1>Enterprise AI Video Analyser Control Center</h1>
          <p>
            This lightweight dashboard accompanies the Telegram-based bot
            implementation located in{" "}
            <code>bot/enterprise_video_bot.py</code>. The Python service handles
            real-time video ingestion, concurrency-safe processing, Gemini-based
            analytics parsing, and APScheduler recovery logic.
          </p>
        </div>
        <div className={styles.ctas}>
          <a
            className={styles.primary}
            href="https://github.com/Design-Arena-Gens/agentic-88a9e4c6"
            target="_blank"
            rel="noopener noreferrer"
          >
            View Repository
          </a>
          <a
            className={styles.secondary}
            href="https://ai.google.dev"
            target="_blank"
            rel="noopener noreferrer"
          >
            Gemini Documentation
          </a>
        </div>
      </main>
    </div>
  );
}
