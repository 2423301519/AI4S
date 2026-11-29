"""Public issue intake shared by the AI4S website and MCP service."""
from urllib.parse import urlencode

AUTH_ERRORS = {
    "github_delivery_not_configured",
    "verify_github_identity_for_this_binding",
    "start_github_delivery_authorization",
    "github_http_401",
    "github_http_403",
}


def submit(repo, publish, title, body, issue_number=0, *, public=False):
    """Publish using the caller's authorized adapter, or return an explicit handoff."""
    title, body = title.strip(), body.strip()
    if not 0 <= issue_number < 2**31 or not body or len(body)>16000 or len(title)>160:
        raise ValueError("invalid_feedback")
    if not issue_number and not title:
        raise ValueError("issue_title_required")
    if "\x00" in title + body:
        raise ValueError("invalid_feedback")

    issues = f"https://github.com/{repo}/issues"
    if not public:
        return {"state":"public_confirmation_required","published":False,"destination":issues,
                "next":"Confirm the member intends to publish these details, then use public=True."}
    try:
        result = publish(title, body, issue_number)
    except ValueError as error:
        if str(error) not in AUTH_ERRORS:
            raise
        url = f"{issues}/{issue_number}" if issue_number else issues + "/new"
        draft = {"body":body}
        if not issue_number:
            draft["title"] = title
        return {"state":"github_web_submission_required","published":False,"url":url,
                "reason":str(error),"draft":draft,
                "next":"Submit this draft once on GitHub. Use the resulting issue or comment URL as the receipt."}
    return result


def issue_list(repo, state="open"):
    if state not in ("open","closed","all"):
        raise ValueError("invalid_issue_state")
    query = "is:issue" + (f" is:{state}" if state != "all" else "")
    return f"https://github.com/{repo}/issues?" + urlencode({"q":query})


def closing_reference(issue_number):
    if not 0 <= issue_number < 2**31:
        raise ValueError("invalid_issue_number")
    return f"Fixes #{issue_number}" if issue_number else ""
