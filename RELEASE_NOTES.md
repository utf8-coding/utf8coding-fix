Linux Beta 支持 x86-64 和 ARM64，基于 [Teamtype 0.9.3](https://github.com/teamtype/teamtype/tree/v0.9.3)。现有共享码、项目和 VS Code 扩展可以继续用。

### 这次修了什么

- **减少重复输入。** 文件在 VS Code 中打开时，后台先保存编辑历史，再由编辑器保存文件。这样能避免编辑器先从磁盘读到远端修改，又把同一笔修改发回去。也修复了快速输入时后台退出、文件名含 `#` 等字符时远端修改发错位置的问题。
- **恢复中断的编辑。** 如果连续收到两笔修改，编辑器只保存了第一笔，后台会根据已确认的保存版本合并离线修改。两人独立输入相同文字时，保留两笔操作。若保存记录和中间文件都已丢失，仍可能出现重复，详见[测试记录](https://github.com/utf8-coding/teamtype-wrapper/blob/v0.1.4_beta/durable/TEST-RESULTS.md)。
- **断线后继续编辑。** 首次加入失败会自动重试。已有本地历史的项目可以离线启动，恢复网络后会尝试上次连接成功的地址。默认支持局域网发现。

### 下载和升级

按 `uname -m` 选择 [Linux x86-64](https://github.com/utf8-coding/utf8coding-fix/releases/download/v0.1.4_beta/teamtype-x86_64-unknown-linux-musl.tar.gz) 或 [Linux ARM64](https://github.com/utf8-coding/utf8coding-fix/releases/download/v0.1.4_beta/teamtype-aarch64-unknown-linux-musl.tar.gz)。在运行 `share` 或 `join` 的机器上停止同步，替换原路径的 `teamtype`，再按原命令启动。遇到 VS Code 编辑问题时，请更新编辑器实际连接的那台机器上的程序。

使用 Agent 的用户可以下载 [Wrapper 运行包](https://github.com/utf8-coding/teamtype-wrapper/releases/tag/v0.1.4_beta)，推荐同时更新 [teamtype-edit 技能](https://github.com/utf8-coding/teamtype-wrapper/tree/v0.1.4_beta/skill/teamtype-edit)。
