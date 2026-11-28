import type { Config } from "tailwindcss";

const config: Config = {
  content: ["./src/**/*.{ts,tsx}"],
  theme: {
    extend: {
      colors: {
        background: "#090d16",
        surface: "#111827",
        panel: "#151e2e",
        border: "#233048",
        foreground: "#e5edf7",
        muted: "#94a3b8",
        accent: "#38bdf8",
      },
    },
  },
  plugins: [],
};

export default config;
