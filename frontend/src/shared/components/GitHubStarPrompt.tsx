const ICEGRAPH_REPOSITORY_URL = "https://github.com/YanivZalach/IceGraph";

const GitHubStarPrompt = () => (
  <p className="text-center text-xs text-slate-500">
    Enjoying IceGraph? Give it a ⭐{" "}
    <a
      href={ICEGRAPH_REPOSITORY_URL}
      target="_blank"
      rel="noopener noreferrer"
      className="text-sky-400 hover:text-sky-300 hover:underline"
    >
      on GitHub
    </a>
  </p>
);

export default GitHubStarPrompt;
