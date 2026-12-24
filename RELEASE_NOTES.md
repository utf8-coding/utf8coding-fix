Windows x64 Alpha 可以直接在 PowerShell 中运行，和 Linux 用户共用项目、共享码及编辑历史。现有 VS Code 扩展可以继续用。

### 这次修了什么

- 修复快速输入时后台退出、远端编辑被重复发回、清空文件后仍显示未保存等问题。含中文、空格或 `#` 的文件可以在不同编辑器中同步。
- 编辑器只保存了部分修改时，后台会从最后确认的版本合并离线输入和撤销。若中间文件被覆盖且没有保存记录，恢复时仍可能重复插入。
- 首次加入失败会自动重试，默认支持局域网发现。已有历史的项目可以离线启动，重连后继续同步。

### 安装

下载 [Windows x64 程序包](https://github.com/utf8-coding/utf8coding-fix/releases/download/v0.1.5_alpha/teamtype-x86_64-pc-windows-gnu.tar.gz)，在同步目录之外解压。把 `teamtype.exe` 所在目录加入用户 `Path`，重新打开终端和 VS Code。升级已有项目时，停止旧进程，替换程序后在原目录运行 `teamtype join`。

使用 Agent 的用户可以下载 [Wrapper 运行包](https://github.com/utf8-coding/teamtype-wrapper/releases/tag/v0.1.5_alpha)。推荐同步更新 [teamtype-edit 技能](https://github.com/utf8-coding/teamtype-wrapper/tree/v0.1.5_alpha/skill/teamtype-edit)，旧脚本可能无法识别 Alpha 版本号。

本版基于 [Teamtype 0.9.3](https://github.com/teamtype/teamtype/tree/v0.9.3)。Windows x64 程序已在 Wine 10 下与 Linux 节点互测，尚未在 Windows 实机上验证。
