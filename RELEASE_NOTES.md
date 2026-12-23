现在可以直接在 Windows x64 上运行 Teamtype，和 Linux 用户一起编辑同一个项目。你可以在 PowerShell 中加入已有项目，也可以从 Windows 发起共享。原有 VS Code 扩展可以继续使用。

### 从 Windows 加入项目

1. 下载 [Windows x64 程序包](https://github.com/utf8-coding/teamtype-windows/releases/download/v0.1.3_canary/teamtype-x86_64-pc-windows-gnu.tar.gz)，解压到项目之外。把 `teamtype.exe` 所在目录加入用户 `Path`，重新打开终端和 VS Code。
2. 在空目录里创建 `.teamtype` 文件夹，把收到的完整一行 `peer=...` 保存为 `.teamtype\config`，使用 UTF-8 编码。
3. 在项目目录运行 `teamtype join`，等文件出现后用 VS Code 打开。下次继续协作时，在原目录运行同一条命令就可以了。

### 这个版本解决了什么

- Windows 和 Linux 现在会把子目录里的同一个文件识别为同一份文档。包含空格、中文和 `#` 的文件名也可以同步。
- VS Code 通过本机命名管道连接。程序会记住每个编辑器发来的文件地址，远端修改能回到原来的标签页。
- 编辑会先保存到磁盘，再发给其他人。进程意外退出后，程序先完成中断的写入，再同步离线修改。历史较长时会分批加载并保存快照。

使用 Agent 时，推荐下载 [Wrapper 运行包](https://github.com/utf8-coding/teamtype-wrapper/releases/tag/v0.1.3_canary) 并更新 [teamtype-edit 技能](https://github.com/utf8-coding/teamtype-wrapper/tree/v0.1.3_canary/skill/teamtype-edit)。

这是 Canary 预发布版。Windows x64 程序已在 Wine 10 下与 Linux 节点互测，覆盖双向同步、断线重连、文件改名和删除、脚本重试及强制退出后的恢复。尚未在 Windows 实机上验证。
