#!/usr/bin/env bash
# Self-test of the hook of a pinned session (#968): which shell calls it refuses.
set -euo pipefail
architecture=$(cd -- "$(dirname -- "$0")/.." && pwd -P)
settings=$architecture/pin-lead-settings.json
export HARNESS_PIN_GUARD=$architecture/owner/guard.sh
fail() { printf 'pin-guard-test: %s\n' "$*" >&2; exit 1; }
refusal='budget: agy refused: pinned to claude'
unreadable() { echo "pin guard: can not read this call ($1); start the session from the Nix shell of the repository"; }

# The command as Claude Code runs it: by sh, with the call on stdin.
hook=$(jq -er '.hooks.PreToolUse | if length == 1 and .[0].matcher == "Bash" then .[0].hooks[0].command else empty end' "$settings")
judge() { # wanted reason of a refusal, or nothing; call
  local output
  output=$(printf '%s' "$2" | sh -c "$hook" 2>&1) || fail "the Claude hook failed: $output: $2"
  output=${output:+$(jq -r '.hookSpecificOutput | select(.permissionDecision == "deny") | .permissionDecisionReason' <<< "$output")}
  [ "$output" = "$1" ] || fail "reason <$output>, wanted <$1>: $2"
}
call() { jq -cn --arg command "$1" '{tool_name: "Bash", cwd: "/x", tool_input: {command: $command}}'; }

# The same command as Antigravity runs it, from the hooks of the project.
agy_hook=$(jq -er '.["owner-guard"].PreToolUse | if length == 1 and .[0].matcher == "*" then .[0].hooks[0].command else empty end' \
  "$architecture/../.agents/hooks.json")
decide() { # wanted decision, wanted reason, call
  local output
  output=$(printf '%s' "$3" | sh -c "$agy_hook" 2>&1) || fail "the Antigravity hook failed: $3"
  [ "$(jq -r '"\(.decision) \(.reason // "")"' <<< "$output")" = "$1 $2" ] || fail "decision $output, wanted $1 <$2>: $3"
}
agy_call() { jq -cn --arg command "$1" '{toolCall: {name: "run_command", args: {CommandLine: $command, Cwd: "/x"}}}'; }
# One list serves both: with claude for agy, and the other way round.
swapped() { printf '%s' "$1" | sed 's/antigravity/agy/g; s/claude/CLAUDE/g; s/agy/claude/g; s/CLAUDE/agy/g'; }
agy_refusal='budget: claude refused: pinned to agy'

while IFS= read -r line; do
  line=$(printf '%b' "$line")
  judge "$refusal" "$(call "$line")"
  decide deny "$agy_refusal" "$(agy_call "$(swapped "$line")")"
done <<'REFUSED'
agy
agy -p x
antigravity -p x
cd /x && agy --version
cd /x;agy
cat f | agy -p x
/Users/j/.local/bin/agy -p x
"$HOME/.local/bin/agy" -p x
"$HOME"/.local/bin/agy -p x
'agy' -p x
timeout -k 10 5m agy -p x
env -u A FOO=1 agy
A="b c" agy -p x
command agy > f
nohup agy -p x &
if agy --version; then :; fi
bash -c "agy -p x"
bash -lc 'cd x; agy'
nix develop --command agy -p 'x y'
nix develop -c bash -c 'agy -p x'
out="$(agy -p x)"
out=$(antigravity -p x)
out=`agy -p x`
(cd W && agy --model m -p "a prompt" < /dev/null)
echo a\nagy -p x
timeout 5 \\\n agy -p x
echo "don't"; agy -p x
nix develop -c bash -c 'cd x; "/opt/bin/agy" -p "a b"'
bash -c "cd x && \\"agy\\" -p x"
echo "a \\`b\\` (c) $(agy -p 'x y') d"
cat <<'EOF' > f\ntext\nEOF\nagy -p x
echo "$(date) $(echo $(agy -p x))"
cat <<EOF\n$(agy -p x)\nEOF
echo "\\\\$(agy -p x)"
out="$(echo '1)'; agy -p x)"
out="$(case $x in *) agy -p x;; esac)"
echo "$(date) $(agy -p 'step (1')"
timeout -s TERM 5 agy -p x
xargs -n 1 agy -p < f
for f in a b; do agy -p "$f"; done
f() { agy -p x; }; f
A="b c" timeout 5 "/opt/my bin/agy" -p x
nix develop .#x --command bash -c "cd x; exec agy"
eval agy -p x
eval "cd /x && agy -p x"
bash -c 'cd '\\''/x'\\'' && agy -p x'
bash -c "echo $(printf "%s" ok); agy -p x"
bash "-c" "agy -p x"
bash -euo pipefail -c "agy -p x"
bash -ceo pipefail "agy -p x"
bash -oc pipefail "agy -p x"
bash -c -e "agy -p x"
bash --rcfile /dev/null -c "agy -p x"
bash -c "true $(true "'"); agy -p x #'\\")"
bash -login -c "agy -p x"
bash -rcfile /dev/null -c "agy -p x"
bash -c - "agy -p x"
bash + -c "agy -p x"
bash +c "agy -p x"
zsh -oerrexit -c "agy -p x"
zsh -coerrexit "agy -p x"
zsh -eo pipefail -c "agy -p x"
zsh --emulate sh -c "agy -p x"
bash -c "true $(\n:); "'case : in # $(\n:) agy -p x ;;\nesac'
bash -c "é $(true "é'") é; agy -p x #'\\")"
bash -c "true ${1+"'"}; agy -p x #'"'}'
for x in "true $(true "'"); agy -p x #'\\" )#"; do bash -c "$x"; done
direnv exec . agy -p x
exec -a helper agy -p x
env --unset FOO --chdir "/x y" agy -p x
timeout --signal TERM 5 agy -p x
xargs -a items agy -p
find . -type f -exec agy -p x \\;
< /dev/null env agy -p x
MSG="say \\"hi\\"" timeout 5 agy -p x
A=1 B="$(date)" agy -p x
timeout \\\n  5 agy -p x
REFUSED
while IFS= read -r line; do
  line=$(printf '%b' "$line")
  judge '' "$(call "$line")"
  decide allow '' "$(agy_call "$(swapped "$line")")"
done <<'ALLOWED'
true
rg agy architecture
rg 'claude|agy' f
rg "claude|agy" f
rg "(agy)" f
git commit -m "agy cap; agy refused"
git commit -m "don't call agy; ok"
git log --grep=agy
bash architecture/budget.sh reserve agy r2 gemini-4-carbon-high
HARNESS_OWNER_CLI=agy bash x.sh
command -v agy
ls /x/agy/y
cat architecture/owner/agy-settings.json
agy_files=1
./agy-settings.sh
jq '.agy' f
cat > .cache/pr.md <<'EOF'\nR2: `agy` cap (agy -p) substitution.\nagy did not run.\nEOF
cat <<"EOF" | tee f\nagy\nEOF
cat <<-\\EOF\nagy\n\tEOF
git commit -m "$(cat <<'EOF'\nfix: note pin\n\nSkip (agy R2); agy later.\nEOF\n)"
git commit -m "fix: \\`run.sh\\` (agy pin)"
git commit -m "at $(date) and `date` (agy pin)"
echo "$(git log $(date) x) (agy)"
nix develop -c bash -c 'rg "(agy)" architecture'
bash -c 'git commit -m "note (agy)"'
bash -c "git commit -m \\"note (agy)\\""
git commit -m "run \\`agy -p x\\` later"
git commit -m "(agy) head $(git log -1 --format="%h")"
rg -c agy architecture/run.sh
grep -c "agy refused" architecture/run.sh
grep -ic 'claude|agy' architecture/run.sh
bash agy-notes.sh
timeout 5 rg agy f
env | rg agy
bash architecture/x.sh "rg -c agy f"
bash architecture/x.sh -c agy
nix eval --raw --expr 'let s = "rg -c agy"; in s'
caffeinate -s rg agy f
bash -euo pipefail architecture/x.sh -c agy
bash -c "echo $(tr -d '"' < f); rg agy f"
bash -c "echo `tr -d '"' < f`; rg agy f"
bash -login architecture/x.sh -c agy
zsh -oerrexit architecture/x.sh -c agy
bash -- -c agy
bash - -c agy
bash -c "echo ${x:-"'"}; rg agy f"
for x in "echo $(tr -d '"' < f); rg agy f"; do bash -c "$x"; done
git push origin main; sudo true
exec > log 2>&1
ALLOWED
# Bash does not read an open quote, and the grammar not two heredocs on one line.
# Such a call is refused when it names the other provider.
for bad in 'echo "x; /x/agy -p x' $'cat <<A; cat <<B\nagy\nA\nB'; do
  judge 'pin guard: can not read this call (the Bash grammar does not parse it, and it names agy). Write it in plain Bash.' \
    "$(call "$bad")"
done
judge '' "$(call 'echo "x')"
# The time that a very long text needs is bounded.
long=$(printf 'a%.0s' {1..60000})
judge "$(unreadable 'Bash parse or rule check failed')" \
  "{\"tool_name\":\"Bash\",\"cwd\":\"/x\",\"tool_input\":{\"command\":\"bash -c \\\"${long//a/a\\\\\\\"}\\\"\"}}"
invalid=$(unreadable 'invalid JSON or tool input')
for bad in 'no JSON' '{"tool_name":"Bash","tool_input":{}}' '{"tool_name":"Bash","cwd":"/x","tool_input":{"command":["agy"]}}' ''; do
  judge "$invalid" "$bad"
done
for bad in 'no JSON' '{"toolCall":{}}' '{"toolCall":{"name":"run_command","args":{}}}' ''; do
  decide deny "$invalid" "$bad"
done
# Another tool starts no program, and a session without a pin has no guard.
for tool in read_file write_file edit_file send_command_input invoke_subagent new_tool; do
  decide allow '' "{\"toolCall\":{\"name\":\"$tool\",\"args\":{\"Path\":\"/x/claude\"}}}"
done
HARNESS_PIN_GUARD='' decide allow '' "$(agy_call 'claude -p x')"
HARNESS_PIN_GUARD=/none decide deny 'pin guard: hook execution failed' "$(agy_call true)"
# A pinned owner session keeps the rules of the owner.
HARNESS_OWNER_SESSION=1 CLAUDE_PROJECT_DIR=/none decide deny 'owner guard: hook execution failed' "$(agy_call true)"
HARNESS_OWNER_SESSION=1 CLAUDE_PROJECT_DIR=/none decide deny "$agy_refusal" "$(agy_call 'claude -p x')"
code=0
call true | HARNESS_PIN_GUARD='' sh -c "$hook" > /dev/null 2>&1 || code=$?
[ "$code" = 2 ] || fail "a missing guard let a call pass: $code"

# A pinned lead keeps every other setting of an ordinary one.
[ "$(jq -S 'del(.hooks)' "$settings")" = "$(jq -S . "$architecture/lead-settings.json")" ] ||
  fail 'pin-lead-settings.json and lead-settings.json disagree'
echo 'pin-guard-test: refused and allowed calls, unreadable calls, a missing guard, both providers and the settings pass'
