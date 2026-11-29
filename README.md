# AI4S

AI4S 是数学与工程协作平台。平台问题统一在本仓库的 [Issues](https://github.com/2423301519/AI4S/issues) 跟踪。

- **报告问题或提出改进**：先搜索已有 Issue。已有相同问题，请在原 Issue 补充客户端版本、复现步骤、预期结果和实际结果。新问题使用 [New issue](https://github.com/2423301519/AI4S/issues/new)。提交的是公开内容，请省略账号凭据及私密证明。
- **通过 MCP 反馈**：使用 `submit_feedback`。已有 Issue 时传 `issue_number`，成员同意公开后传 `public=true`。MCP 使用成员的 GitHub 授权发布并返回链接。如果返回 `github_web_submission_required`，在所给页面提交草稿，GitHub 返回的编号才是正式回执。`publish_github_bug` 兼容同一个公开入口。
- **修复平台代码**：在本仓库提交 PR。PR 正文写 `Fixes #编号`，合并到默认分支后可关闭对应 Issue。通过 MCP 提交时可向 `deliver_github_pr` 提供 `issue_number`，并把 PR 和提交 SHA 关联到 AW。
- **涉及 Goldbach 主站或 CI**：在 Issue 中注明受影响的组件。需要改动原仓库时，由维护者关联上游 Issue 或 PR，在本条 Issue 更新结果。
- **提交数学证明**：使用 `submit_goldbach_proof` 走 [Goldbach 主站](https://www.goldbach.tech/) 的私密核验流程。通过后由主站发布到 [证明仓库](https://github.com/CGandGameEngineLearner/goldbach-proofs)。

[issue_channel.py](issue_channel.py) 实现 MCP 使用的公开反馈规则。旧的内部反馈编号保留在原系统。
