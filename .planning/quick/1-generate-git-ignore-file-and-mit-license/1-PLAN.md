---
phase: quick
plan: 1
type: execute
wave: 1
depends_on: []
files_modified:
  - .gitignore
  - LICENSE
  - README.md
autonomous: true
requirements: []
must_haves:
  truths:
    - ".gitignore prevents Go binaries, IDE files, and OS junk from being tracked"
    - "MIT LICENSE file exists with correct year and author"
    - "README.md provides a clear project overview with build and run instructions"
  artifacts:
    - path: ".gitignore"
      provides: "Go project ignore rules"
    - path: "LICENSE"
      provides: "MIT license text"
    - path: "README.md"
      provides: "Project documentation"
  key_links: []
---

<objective>
Generate .gitignore, MIT LICENSE, and README.md for the tick-engine project.

Purpose: The repository is missing standard OSS project files -- no .gitignore (a 24MB binary is currently tracked), no license, and no README.
Output: Three files at the repository root: .gitignore, LICENSE, README.md
</objective>

<execution_context>
@/Users/lee/.claude/get-shit-done/workflows/execute-plan.md
@/Users/lee/.claude/get-shit-done/templates/summary.md
</execution_context>

<context>
@.planning/PROJECT.md
@go.mod
</context>

<tasks>

<task type="auto">
  <name>Task 1: Create .gitignore, LICENSE, and README.md</name>
  <files>.gitignore, LICENSE, README.md</files>
  <action>
Create three files at the repository root:

**`.gitignore`** -- Standard Go project ignore file:
- Go binary outputs: `tick-engine`, `*.exe`, `*.dll`, `*.so`, `*.dylib`, `/bin/`, `/dist/`
- Test artifacts: `*.test`, `*.out`, `coverage.out`, `coverage.html`
- IDE/editor: `.idea/`, `.vscode/`, `*.swp`, `*.swo`, `*~`
- OS files: `.DS_Store`, `Thumbs.db`
- Go workspace: `vendor/` (if not vendoring), `go.work`, `go.work.sum`
- Environment: `.env`, `.env.*`
- Raft data directory: `raft-data/`, `data/`

**`LICENSE`** -- MIT License:
- Year: 2026
- Author: Lee L (from git config user "Lee" and GitHub handle "leonlee")
- Standard MIT license text verbatim

**`README.md`** -- Project README with these sections:
- Title: "Tick Engine"
- One-paragraph description drawn from PROJECT.md: distributed scheduling system in Go, cron/one-time/interval schedules, multi-tenant, partition-based leasing, at-least-once delivery, PostgreSQL store
- **Features** section: bullet list of key capabilities (multi-tenant isolation, schedule types with timezone, horizontal scale-out via partition leasing, configurable failure policies, misfire policies, dead-letter queue with replay, DAG cycle detection, audit logging)
- **Requirements** section: Go 1.25+, PostgreSQL
- **Getting Started** section: `go build -o tick-engine ./cmd/...` to build, `./tick-engine` to run (note: requires config.toml and PostgreSQL)
- **Configuration** section: mention `config.toml` in project root, environment variable overrides
- **License** section: "MIT -- see LICENSE"
- Keep it concise. No badges, no emojis. Use plain markdown.
  </action>
  <verify>
    <automated>test -f .gitignore && test -f LICENSE && test -f README.md && grep -q "MIT" LICENSE && grep -q "tick-engine" .gitignore && grep -q "Tick Engine" README.md && echo "PASS"</automated>
  </verify>
  <done>All three files exist at repository root. .gitignore covers Go binaries and common artifacts. LICENSE contains MIT text with 2026 and author. README.md describes the project with build instructions.</done>
</task>

</tasks>

<verification>
- `cat .gitignore` shows Go-appropriate ignore rules including the `tick-engine` binary name
- `head -3 LICENSE` shows "MIT License" with correct year
- `head -10 README.md` shows project title and description
</verification>

<success_criteria>
- .gitignore prevents Go binaries, IDE files, OS junk, and env files from being tracked
- LICENSE is valid MIT with year 2026 and correct author
- README.md provides clear project overview, features, requirements, and build instructions
</success_criteria>

<output>
After completion, create `.planning/quick/1-generate-git-ignore-file-and-mit-license/1-SUMMARY.md`
</output>
