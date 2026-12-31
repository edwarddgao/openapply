---
name: job-applications
description: Apply to job postings through ATS forms. Use when the user asks to apply to jobs, fill job applications, process a shortlist, handle Greenhouse/Lever/Ashby/Workday-style forms, upload resumes, answer work authorization or EEO questions, retrieve application security codes, or continue a batch of applications.
---

# Skill: Job Applications

Pragmatic workflow for applying to jobs on behalf of a user through ATS forms.

## Required Tools

- Use the `agent-browser` CLI for application pages (the launcher prepares the session).
- Use `python3 scripts/gmail_imap.py` when a verification-code or account email is needed, and only for this role's code or link.
- Launcher runs are sandboxed: there is no direct network (`curl` fails), and only files in the current folder are readable. If a command answers `refused by the launcher`, it is not allowed for role agents; do not look for a way around it. Save screenshots with a plain name such as `shot.png`.

## Operating Principles

- Submit completed applications when the available user profile information is sufficient.
- Do not invent facts. If a required answer cannot be inferred from the resume, known preferences, or prior user instructions, ask one short clarifying question.
- Prefer truthful, conservative answers for authorization, sponsorship, location, relocation, start date, experience, and demographic questions.
- For voluntary EEO/demographic fields, choose decline, prefer not to answer, or equivalent unless the user explicitly provided preferences.
- If a role has a hard blocker such as required citizenship, clearance, untrue location commitment, unavailable role, expired session, captcha failure, or anti-spam rejection, mark it blocked and move on.
- Do not use generated cover letters unless the user asks for cover letters.
- Keep progress updates concise: submitted, blocked, needs code, or needs user input.

## Default User Profile Fields

Before applying, read the persisted applicant profile first:

```bash
/Users/edwarddgao/openapply/config/applicant-profile.json
```

Treat this profile as the source of truth for recurring applicant facts. Do not print or dump the full profile into logs; read only the fields needed for the application. If the profile lacks a required answer, derive it from the resume or prior user instruction, then ask before submitting if still unknown.

Required profile fields:

- Legal name
- Email
- Phone
- Location
- LinkedIn
- GitHub or portfolio
- Resume PDF path
- Degree, school, graduation date
- Work authorization by country
- Sponsorship requirement by country
- Earliest start date
- Relocation and onsite willingness
- Years of full-time professional experience
- Transcript availability
- Desired salary / compensation preference

If any field is unknown and required, ask before submitting.

## Browser Workflow

1. Prefer the launcher-prepared session (scripts/apply.py opens the application URL before handing off). When opening a URL yourself, use:
   `agent-browser --headed --session-name openapply --args "--disable-blink-features=AutomationControlled" open <url>`.
2. If reusing an existing daemon, remember launch flags are ignored after the daemon starts. Close/restart that session before changing `--profile`, `--headed`, or `--args`.
3. Open the application URL with `agent-browser` in the active application session.
4. Inspect the page with the text accessibility tree first: `agent-browser snapshot -i --compact` (and add `--depth N` or `-s <selector>` to scope long forms). Use this to identify ATS type and required fields. Do **not** take a full-page screenshot — long ATS forms (Greenhouse, Workday) routinely exceed 2000px and Claude/Codex will reject the image, blocking the whole role. Only use `agent-browser screenshot` (without `--full`) on a small selector when the text snapshot is genuinely insufficient (e.g., visual captcha or canvas-based widget). Re-snapshot after meaningful DOM changes; do not periodically poll with screenshots.
5. Fill basic fields first: name, email, phone, location/country.
6. Upload the resume by its absolute path (`resume_pdf` in the applicant profile). Never pass a relative path such as `config/resume/...`: the browser resolves it from its own directory, attaches nothing, and on Ashby freezes the agent-browser session.
7. Fill profile links and education fields.
8. Answer work authorization and sponsorship fields from user facts.
9. Answer voluntary EEO/demographic fields with decline/prefer-not-answer unless instructed otherwise.
10. Submit the form.
11. Confirm success by checking for a confirmation URL or text such as `received your application`, `thanks for applying`, `already received`, or `confirmation`.
12. If blocked, capture the exact visible error and proceed to the next role if the user asked for batch progress.
13. Always close every `agent-browser` session created for the role before finishing, whether submitted, blocked, or needs input.

## External Codex Subagents

- `scripts/apply.py` is the launcher for batch runs: it selects roles from the shortlist, prepares one agent-browser session per role (close stale session, open the application URL, wait for settle), starts one `codex exec` subagent per role, records outcomes in `applications/status.jsonl`, and writes per-role logs to `applications/codex-subagent-logs/`.
- Assign one role per Codex subagent unless the user explicitly requests batching inside a subagent.
- Give every subagent a unique `agent-browser --session` name such as `codex-company-role-subagent`.
- For a manual one-off outside the launcher:

```bash
codex exec \
  -C "/Users/edwarddgao/openapply" \
  -s danger-full-access \
  -c 'model_reasoning_effort="low"' \
  --output-last-message "applications/codex-subagent-logs/<company-role>.txt" \
  "Apply to exactly one role: <company> - <role> at <url>. Use the already-prepared agent-browser session <unique-session>; do not relaunch the browser. Do not dump large page data. Close the browser session before finishing. Return one concise status line only: Submitted / Blocked / Needs input." \
  > "applications/codex-subagent-logs/<company-role>-run.log" 2>&1
```

- `danger-full-access` is used because subagents need the agent-browser daemon and the resume/config paths outside the sandboxed workspace. Only use it for narrow, single-role prompts.
- Redirect Codex's verbose run log to a file and read `--output-last-message` for the final status. This keeps coordinator output compact and avoids flooding the main thread with snapshots.
- Prompts should include concrete known answers and explicitly say not to read long docs or dump large page data unless needed.
- The main coordinator should close any remaining browser sessions after Codex returns, even if the subagent says it cleaned up.

## Simplify Copilot Autofill

Simplify Copilot autofill is only usable from the user's live signed-in Chrome (where the extension is installed and authenticated), driven interactively via the Chrome MCP tools. Do not attempt to load the extension or its auth state into agent-browser sessions: the extension path and saved auth-state JSON this skill previously referenced no longer exist, and injecting saved state does not produce an authenticated session. In agent-browser sessions, fill forms directly from the applicant profile.

- In the live-Chrome flow: click `Autofill this page`, wait for completion, then inspect remaining empty/invalid required fields. The agent handles any remaining required answers, file uploads, consent checkboxes, captcha/security-code flows, and final submission.
- Treat Simplify as a helper, not an authority. Verify field values before submitting, especially work authorization, sponsorship, custom questions, EEO, consent checkboxes, and stale/incorrect profile fields.

## Greenhouse Notes

- Never press Enter anywhere inside a Greenhouse form, including inside a React select: Enter submits the form. Commit a select by clicking the option, then re-snapshot to verify the value; if a select will not take a value, report it rather than retrying with the keyboard. (2026-10-08: an Enter press to reselect Work Authorization submitted a real application during a no-submit dry run.)

- Direct job-board URLs are often more reliable than embedded iframes.
- If clicking submit does not work, try `document.querySelector('form').requestSubmit()`.
- Greenhouse security-code fallback uses 8-character codes and fields commonly named `#security-input-0` through `#security-input-7`.
- Fetch the security code with one command. It searches both US and EU Greenhouse senders over IMAP, polls until the mail lands, and prints the code as JSON:

```bash
python3 scripts/gmail_imap.py security-code --company "COMPANY" --wait 90
```

```json
{
  "code": "N9NYu5Bu",
  "subject": "Security code for your application to COMPANY",
  "received": "2026-08-24T09:14:14+00:00",
  "context": "Copy and paste this code into the security code field on your application: N9NYu5Bu After you"
}
```

- Codes are 8 characters and **case-sensitive and mixed-case** (`N9NYu5Bu`, `xQHmGBMT`). Type them exactly as printed; do not upper-case them.
- Check `context` before using the code — it is the surrounding sentence, so a wrong match is visible rather than silent.
- Exit codes: `0` code found, `1` no matching mail within `--wait` (trigger the resend and retry once), `2` credentials missing or rejected.
- On exit `2`, every security-code role in the batch will fail the same way. Report `blocked_on_gmail_auth` (do not ask the user for codes role-by-role); these roles stay retryable once the app password is restored. The command's own error text says how to re-add it.

- If React select widgets show values but validation still fails, inspect `window.__remixContext.state.loaderData` for `submitPath`, `confirmationPath`, `jobPost.questions`, and `jobPost.fingerprint`. Submit via Greenhouse's JSON endpoint only when the UI is clearly broken and the payload can be built from visible user-entered values.
- Greenhouse API payload shape:

```json
{
  "job_application": {
    "first_name": "...",
    "last_name": "...",
    "email": "...",
    "phone": "...",
    "resume_url": "...",
    "resume_url_filename": "resume.pdf",
    "answers_attributes": {
      "QUESTION_ID": {
        "question_id": "QUESTION_ID",
        "priority": 0,
        "text_value": "..."
      }
    },
    "demographic_answers": [],
    "data_compliance": {},
    "attachments": {},
    "from_job_board_renderer": true,
    "employments": []
  },
  "fingerprint": "..."
}
```

- For Greenhouse yes/no select questions, use `boolean_value: 1` for Yes and `boolean_value: 0` for No when the option values are `1` and `0`.
- If Greenhouse returns `captcha-failed` with `security_code_recipient`, retrieve the email code and resubmit with `security_code` instead of a captcha token.

## Lever Notes

- Lever commonly blocks automated submissions with hCaptcha or generic verification errors; headed sessions can succeed where headless ones fail.
- Try normal UI submission first through `#btn-submit`.
- Lever forms may show a false resume-size message (`File exceeds the maximum upload size of 100MB`) even when the upload succeeds and `resumeStorageId` is populated. Do not treat that UI message as final by itself.
- Check form state before submit:

```js
({
  valid: document.querySelector('form')?.checkValidity?.(),
  hcaptchaLen: (document.querySelector('#hcaptchaResponseInput')?.value || '').length,
  resumeStorageId: document.querySelector('[name=resumeStorageId]')?.value,
  errors: Array.from(document.querySelectorAll('.error-message')).map(e => e.innerText).filter(Boolean),
})
```

- If the hCaptcha response is empty and Lever's page script exposes `captchaId`, execute that rendered widget and wait for `#hcaptchaResponseInput` to populate:

```js
hcaptcha.reset(captchaId);
hcaptcha.execute(captchaId);
```

- For Lever location fields, use `/searchLocations` with the current hCaptcha response and set both visible and hidden location fields from Lever's returned location object:

```js
const h = document.querySelector('#hcaptchaResponseInput')?.value || '';
const res = await fetch('/searchLocations?text=' + encodeURIComponent('Toronto') + '&hcaptchaResponse=' + encodeURIComponent(h), { credentials: 'include' });
const loc = (await res.json())[0];
document.querySelector('#location-input').value = loc.name;
document.querySelector('#selected-location').value = JSON.stringify(loc);
```

- If the visible submit button stays blocked by the stale resume-size UI after the form is valid and hCaptcha has a fresh token, hide the stale UI error and click Lever's hidden validated submit button:

```js
document.querySelector('.resume-upload-oversize')?.style.setProperty('display', 'none');
document.querySelector('#hcaptchaSubmitBtn')?.click();
```

- If Lever returns `Application submitted!`, `/thanks`, or `Application already received`, count the role as handled.
- If Lever still returns `There was an error verifying your application. Please try again.` after a fresh hCaptcha token and hidden validated submit, mark blocked or ask the user to solve/retry manually in the headed browser.

## Ashby Notes

Ashby embeds Google invisible reCAPTCHA v3 + SEON device fingerprinting and silently scores how human the session looks. A low score returns "Your application submission was flagged as possible spam."

### What actually drives the spam score (measured 2026-06-10 across the full ledger)

The score is dominated by **session identity**, not the browser binary or interaction style:

- Anonymous agent-browser sessions get flagged 50-86% of the time regardless of `--executable-path` (real Chrome vs bundled Chromium made no difference), cookie/state injection, or humanized interaction. Expect a high flag rate and do not burn time fighting it.
- The user's live signed-in Chrome (real profile, real Google session, driven via Chrome MCP) passed 8/8, including roles and companies that had been repeatedly flagged through agent-browser minutes earlier.
- Profile *copies* do not carry the Google login (session cookies are device-bound), so `--profile <chrome-profile>` and storage-state JSON loading do not fix this.
- Volume concentration also flags: ~20 applications to one company in one cycle got 1 submitted / rest flagged. Spread per-company volume across days.

Practical rules for agent-browser sessions: use the launcher-prepared session as-is, fill the form correctly (see mechanics below), submit once, and read the result. A spam flag is **Blocked** — do not retry the same role in the same session. Flagged roles CAN be successfully resubmitted later from the user's live Chrome.

### Filling mechanics

Ashby's React custom controls do NOT register `agent-browser click`, coordinate clicks, or `press`. Use these:
- Scan every field wrapper with `document.querySelectorAll('[class*="fieldEntry_17tft"]')` — this catches radio/checkbox-group `<fieldset>` fields a `.ashby-application-form-field-entry` selector misses. Missing a required group field → submit fails "needs corrections".
- Text / textarea / file inputs: `agent-browser fill` and `agent-browser upload` work. System fields have stable ids `#_systemfield_name`, `#_systemfield_email`, `#_systemfield_resume`. Re-snapshot after a resume upload — refs shift.
- **Yes/No button questions:** backed by a hidden `<input type=checkbox>` whose `name` is the question UUID, with visible Yes/No buttons. Answer **Yes** → `check 'input[name="<uuid>"]'`. Answer **No** → `check` then `uncheck` that same input (a lone uncheck on an already-unchecked box is a no-op; you must end on a fired change event). Verify the chosen button gained a class containing `active`.
- **Real radios** (`<input type=radio>` — single acknowledgment radios and yes/no radio groups) and **multi-select checkbox groups:** `agent-browser ... check '<selector>'` works. Multi-select checkboxes are commonly keyed by `name="<option label>"`.
- **Combobox / location typeahead:** `type` the query into `input[role=combobox]`, wait for `[role=option]` to render, then commit the option via eval (a plain `.click()` will not commit it):
  ```js
  const o=[...document.querySelectorAll('[role=option]')].find(x=>x.textContent.trim()==='<value>');
  ['pointerdown','mousedown','pointerup','mouseup','click'].forEach(t=>o.dispatchEvent(new MouseEvent(t,{bubbles:true,cancelable:true,view:window})));
  ```
- **Submit:** eval `.click()` on the `<button>` whose text matches `/submit application/i`.
- Before submitting, re-scan every `[class*="fieldEntry_17tft"]` and confirm each required field is filled/answered. Submitting incomplete triggers a "needs corrections" round-trip = a second reCAPTCHA roll; avoid it.

### Reading the submit result (submit returns HTTP 200 even on failure — read the page text)

- "Your application was successfully submitted." → **Submitted**.
- Text contains "flagged as possible spam" → **Blocked** (reCAPTCHA score too low). Do not retry the same role this session.
- "needs corrections — Missing entry for required field: X" → fill X, resubmit once.
- "We couldn't submit your application" with wording about a per-candidate application limit, or a duplicate / reapply-cooldown message ("wait N months before reapplying") → **Blocked**, but note this is NOT a spam flag (reCAPTCHA passed; the company's own policy blocked it). The role is just un-submittable; move on.

### Honesty

Answer every question from the applicant profile, application policy, and resume. Do NOT answer technical-knowledge screening questions ("explain X", "what is Y", "write code for Z") or guess on export-control / "are you a US person" country-list questions — return Needs input for those.

## Workday Notes

The user has authorized a candidate account on every Workday tenant, all with one shared password (2026-09-22). It is in `$OPENAPPLY_WORKDAY_PASSWORD` when the launcher prompt says so; if the prompt does not mention it, do not create accounts or reset passwords.

- **Never expose the password.** Type it only as the shell variable: `agent-browser fill <ref> "$OPENAPPLY_WORKDAY_PASSWORD"`. Do not echo it, read it back from the page, or put it in any output.
- The tenant is the first label of the host: `nvidia.wd5.myworkdayjobs.com` → `nvidia`.

### Getting signed in

1. Open the job URL and click **Apply**. Prefer **Autofill with Resume** (upload the resume PDF); **Use My Last Application** is also fine. Avoid **Apply with LinkedIn**/**Apply with Indeed**.
2. At the sign-in dialog, try **Sign In** with the profile email and the shared password first.
3. Workday gives the same error for "no account" and "wrong password" (`You may have entered the wrong email address or password or your account might be locked`), so a failed sign-in does not mean an older account exists. Click **Create Account** next: email, password, verify password, tick the terms checkbox, submit. Leave the hidden "website" field empty.
4. **Create Account often shows no confirmation at all: the form just stays as it was. That is normal, not a failure, and it does not mean an account already existed.** Do not click it a third time and do not go to Forgot password. Switch back to **Sign In** and sign in again with the same email and shared password. Three outcomes:
   - You land on the application: carry on.
   - Workday says the account must be verified (or offers **Resend Account Verification**): run `python3 scripts/gmail_imap.py workday-link --tenant <tenant> --kind activate`, open the `link`, then sign in and reopen the job URL if the redirect does not land back on the application. If the lookup exits 1, click the resend link on the sign-in page and run it once more with `--wait 180`.
   - The same wrong-email-or-password error again: only now is it an older account with a different password. Go to step 5.
5. Password reset is the last resort, because the reset mail does not come for an account that is unverified or does not exist (2026-11-10: in 261 of 266 roles blocked this way no Workday mail reached the inbox or Spam at all, and later sign-ins on the same tenants found an unverified account). Click **Forgot your password?**, submit the email, then run `python3 scripts/gmail_imap.py workday-link --tenant <tenant> --kind passwordreset`, open the returned `link`, set the new password to the shared one, and sign in.
6. Run `workday-link` in the foreground and wait for it: it polls the inbox itself for up to 120s and prints the link. Never run it in the background and never end your turn with "waiting for the email" — there is no later turn, so the role is lost (aptiv, baincapital 2026-09-23). Give the Bash call a timeout longer than the wait (`--wait 180` needs at least 200s), or it is pushed to the background. On exit 1 (nothing arrived), click the page's **Resend** link if there is one and run it once more with `--wait 180`; if that also exits 1, return **Blocked - workday_email_link_missing: <kind> for <tenant>** and say which of steps 3-5 you completed; the launcher retries these roles on a later night. On exit 2, return **Blocked - blocked_on_gmail_auth**.
7. Change nothing else on the account (email, profile settings, job alerts, talent community opt-ins).

### Filling the pages

Workday walks through ~5 pages with **Save and Continue**; errors show as a red banner/count at the top. Re-snapshot after every page.

- **My Information**: "How did you hear about us" → pick a job-board/website option (e.g. `Job Board`, `Company Website`, `Other`); "Previously worked for <company>?" → No unless the profile says otherwise. Phone device type `Mobile`. Country dropdown before the address fields (it re-renders them).
- **My Experience**: resume parsing pre-fills work and education. Check each entry against the resume and fix garbled titles/dates; delete blank entries Workday leaves behind (they fail validation). Education: the profile's degree/school/dates. Add LinkedIn/GitHub/portfolio under Websites. Skills and languages are optional; skip unless required. If it demands employment history that is not on the resume, return Needs input.
- **Application Questions**: answer from the profile and policy exactly as for other ATSs (Common Answer Policy below).
- **Voluntary Disclosures**: decline/`I do not wish to answer` for demographics; tick the required terms/consent checkbox.
- **Self Identify** (disability): `I do not want to answer`, the applicant's name, and today's date.
- **Take Assessment / WOTC** (Work Opportunity Tax Credit questionnaire, often from a third-party vendor): it opens in a new tab or window. Run `agent-browser tab list`, switch to the new tab, and pick the opt-out/decline path (`Opt Out`, `I do not wish to participate`). If no opt-out exists, answer every question `No`/`Decline`. Then switch back to the Workday tab and continue.
- **Review**: submit.

Mechanics: Workday dropdowns are buttons that open a listbox; click the button, then the option. Prompt/multiselect fields (school, field of study, "how did you hear") are search boxes: type, press Enter, click the matching result. Date fields are MM/YYYY segments; fill each segment separately.

### Result

- **Submitted**: an "Application Submitted"/"Congratulations" page, or the role listed under **My Applications/Candidate Home**. Include the page URL.
- "You have already applied for this job" → **Submitted** (already applied), with that text.
- Assessments, video interviews, or a required cover letter with no policy answer → **Needs input** with the exact requirement.

## Oracle Recruiting Notes

- Postings are `<host>.oraclecloud.com/hcmUI/CandidateExperience/.../job/<id>`. No account or password: **Apply** asks for the profile email and acceptance of the terms, then usually emails a 6-digit code.
- When the page asks for the code, run `python3 scripts/gmail_imap.py oracle-code --wait 120` in the foreground (Bash timeout over 120s) and type the returned `code`. Check that `from`/`subject` name this employer. On exit 1, use the page's resend option once and run it again; if that also fails return **Blocked - oracle_code_missing**.
- Leave marketing and job-alert opt-ins unchecked. The e-signature is the applicant's legal name.
- Success is a thank-you / "application submitted" page. If the site says the applicant already applied, report **Submitted** (already applied).

## Meta Notes

- `metacareers.com` applications are one page and need no account; do not sign in or sign up. Skip the AI assistant panel.

## Amazon, Microsoft and Apple Notes

The user signed in to these careers sites in Chrome (2026-12-30), and the browser session carries that login.

- Use the existing session only. If a sign-in, password, passkey or one-time-code page appears, return **Blocked - not_signed_in: <site>**. Never sign in, create an account, use a "Sign in with ..." button, or sign out.
- Fill what the application asks for, including contact, resume and work history stored on the candidate profile. Change no account settings (email, password, security, alerts, marketing).
- Upload the profile resume even if an older one is on file, and correct any prefilled value that disagrees with the applicant profile or resume.
- Answer years-of-experience and prior-employment questions exactly as the resume supports. The resume lists earlier Amazon experience, so "have you worked at Amazon" is not automatically No.
- Apply to this one role only; skip suggested roles. If the site says the applicant already applied, report **Submitted** (already applied). If it reports an application limit, return **Blocked - application_limit** with its wording.

## Eightfold Notes

- One-page form at `/careers/apply?pid=<id>&domain=<employer>`. Upload the resume first: a **Candidate Privacy** dialog then opens, and the file only registers after **I Acknowledge** (Netflix, 2026-12-30). A file count of 0 on the input is normal; check that the Resume section shows the filename.
- A signed-in profile may already hold an **old** resume (Qualcomm shows `Edward_Gao_resume.pdf`; the current file is all lower case). Replace it with the profile resume every time, and confirm the section then shows exactly that filename.
- Answers saved from earlier applications come prefilled. Compare each with the applicant profile: for gender, race, veteran and disability pick the decline option wherever the list has one, and in the final line name any that has none.
- The upload prefills contact fields from the resume. Fix the city, which it can take from an old job.
- Its dropdowns do not filter as you type: open one, click the option itself, and read the value back.
- Some employers (Qualcomm) ask for the profile email and send a 6-digit code before showing the form; the user is fine with that (2026-12-30). Run `python3 scripts/gmail_imap.py eightfold-code --wait 120` in the foreground (Bash timeout over 120s), check that `from` names this employer, and type the `code`. On exit 1 resend once and retry, then return **Blocked - eightfold_code_missing**. A page that wants a password instead: **Blocked - not_signed_in**.

## Workable Notes

- Postings are `apply.workable.com/j/<shortcode>`; the form is at `/j/<shortcode>/apply` (or the **Apply for this job** tab). No candidate account is needed; do not create one.
- The form is one page: personal information (first/last name, email, phone are usually required), resume upload, then the employer's own questions. Upload the resume first: Workable parses it and may prefill fields, so re-check every prefilled value against the profile before submitting.
- Workable has Cloudflare Turnstile enabled on applications. In the normal headed Chrome profile it is usually invisible. If an interactive challenge appears, or submission fails with a verification error, mark the role **Blocked** with `Turnstile challenge` in the detail; do not try to solve or work around it.
- Success shows a thank-you / "application submitted" page; a form that stays put with red field errors is not submitted.

## Custom ATS Notes

- Be cautious with account creation and multi-step applications on ATSs other than Workday.
- If such a site requires login, persistent account setup, assessment, or detailed employment history not present in the resume, ask before continuing.
- Avoid saving credentials or making permanent account changes unless the user explicitly asks.

## Common Answer Policy

- Sponsorship: answer from `/Users/edwarddgao/openapply/config/applicant-profile.json`. For the current user, the persisted profile says sponsorship is not required now or in the future.
- Current authorization: answer by country from the persisted profile, not by desire to work there. For the current user, the persisted profile says current/legal authorization is `Yes` for the United States, Canada, and the United Kingdom.
- Relocation: answer yes only if the user has said they are willing to relocate or the role instructions already established that preference.
- Onsite/hybrid: answer yes only if the user has confirmed willingness for that location/schedule.
- Start date: use the user's known availability; if unknown and required, ask.
- Transcript: the current user does not have a transcript available. If a transcript upload is required and no transcript is available, re-upload the resume PDF rather than blocking.
- Desired salary: the current user's salary preference is negotiable. Use `Negotiable` for free-text salary fields. If a salary dropdown has no negotiable/equivalent option, choose a reasonable range overlapping the posted compensation range when available; otherwise ask.
- Years of experience: use full-time professional experience only if the question specifies full-time professional experience; do not count internships unless wording allows it.
- Education: use the resume's degree/school/graduation date. For the current user, McMaster University B.Eng. Software is `September 2019` to `May 2025` when a form requires month/year dates.
- Pronouns: if required and no decline option exists, use the user's known preference; otherwise ask.
- Written answers (required free-text questions that ask for more than a fact: "describe", "tell us about", "why this company/role", "what interests you", "explain how", or any box expecting a sentence or more): do not write these yourself. Run
  `python3 /Users/edwarddgao/openapply/scripts/compose_answer.py --company <slug> --title "<title>" --question "<question verbatim>"` (add `--context "<posting excerpt, options or character limit>"` when the form gives one, and `--max-words N` for tight limits) and paste its output into the field exactly as printed. It drafts with Opus from the profile, policy and resume only. If it prints `NO_TRUTHFUL_ANSWER: ...` (exit code 2), the materials do not support an answer: apply the usual rule (**Blocked** / **Needs input** quoting the question); never answer such a question yourself. Short factual fields (salary, years, a tool name, a URL, a one-word preference) stay with you. Cover letters remain off unless the user asks (see above).
- Negative screening questions: default `No` for required questions asking whether a risk, exception, restriction, conflict, violation, disciplinary/legal issue, debarment, sanctions exposure, politically exposed/government/state-owned affiliation, family relationship, non-compete, prior termination, or similar adverse condition applies to the applicant or immediate family unless the user has explicitly provided different information. If the question asks for an affirmative capability, commitment, consent, or factual preference instead, answer from known facts rather than defaulting.

## Blocker Log Format

When summarizing progress, use concise status lines:

- `Submitted: Company - Role - confirmation URL`
- `Blocked: Company - Role - exact blocker/error`
- `Needs input: Company - Role - specific question`

## Completion Criteria

- A role is complete only when the confirmation page or success response is verified.
- A role is blocked when a retry would require user action, a captcha/anti-spam challenge cannot be completed, the posting is unavailable, or a required answer is unknown.
- For batch work, continue to the next role after a confirmed submission or blocker unless the user asked to stop.
- All browser sessions created for the role must be closed before reporting final status.
