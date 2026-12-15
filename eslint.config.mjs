// Catches names used without being defined and duplicate keys. Run with: npm run check
import globals from "./test/eslint-globals.mjs";

export default [{
  files: ["src/**/*.js", "test/**/*.mjs"],
  languageOptions: { ecmaVersion: 2024, sourceType: "module", globals },
  rules: { "no-undef": "error", "no-dupe-keys": "error", "no-unused-vars": ["error", { argsIgnorePattern: "^_", varsIgnorePattern: "^_" }] },
}];
