基于 [Teamtype 0.9.3](https://github.com/teamtype/teamtype/tree/v0.9.3)。这次修复了重启后同一段文字出现两次的问题，降低了打开长历史项目时的内存峰值，还让脚本能在断线后安全重试。

### 为什么只输入一次，重启后却出现两份？

我们用两台机器复现了这个问题。甲输入一行，乙收到后已经把它写进文件，但还没把这次编辑保存到 `.teamtype/doc` 就退出了。乙重启时发现文件里多了一行，把它当作一次新的离线输入。两端重新连接后，原来的编辑和这次新输入都生效，同一行就出现了两次。

本版在发送本地修改前先把它保存到磁盘。收到远端修改时，也会先记下原始操作和要写入的内容，再替换工作文件。即使进程在中途被强制结束，下次启动也能接着完成原来的编辑，然后再读取离线期间的修改。

**哪台机器重启后会出现重复，就优先升级哪台。** 发起共享的 `share` 和加入项目的 `join` 都适用。程序按操作记录恢复，所以两个人各自写下的相同文字仍会保留两份。

### 老项目启动时能省多少内存？

程序改为分批读取历史，每累计 1 MiB 增量或 512 次提交就保存一次完整快照。编辑量小时，第一笔修改满 10 分钟也会保存。下次启动可以直接读取快照，编辑历史仍然完整。

我们在 Linux x86-64 上连续替换了 24 次 64 KiB 文本，用同一份历史测量启动表现。基准是已修复重复插入、尚未优化内存的版本。

| 启动条件 | 进程内存峰值 | 启动耗时 |
| --- | ---: | ---: |
| 优化前 | 1,293.6 MiB | 4.31 秒 |
| 本版首次加载相同历史 | 340.9 MiB | 6.55 秒 |
| 本版保存快照后再次启动 | 186.2 MiB | 1.02 秒 |

这次测试中，首次启动峰值降低约 74%，耗时增加 2.24 秒。保存快照后，下一次启动更快。

### 脚本提交后没收到回复，能再发一次吗？

可以。首次提交时给 `edit` 或 `replaceOnce` 指定 `operationId`。断线后，用相同 ID 和参数向原节点的同一项目重试。上次已经执行成功，程序就返回 `already_applied`，跳过这次写入。同一 ID 搭配不同参数会被拒绝。

### 下载和升级

根据 `uname -m` 选择 [Linux x86-64](https://github.com/utf8-coding/utf8coding-fix/releases/download/v0.1.2_beta/teamtype-x86_64-unknown-linux-musl.tar.gz) 或 [Linux ARM64](https://github.com/utf8-coding/utf8coding-fix/releases/download/v0.1.2_beta/teamtype-aarch64-unknown-linux-musl.tar.gz)。停止 `share` 或 `join`，替换原路径的 `teamtype`，然后在原目录按原命令启动。共享码、项目历史和 VS Code 扩展都可以沿用。

使用 Agent 的用户可以直接下载 [Wrapper 解压运行包](https://github.com/utf8-coding/teamtype-wrapper/releases/tag/v0.1.2_beta)。推荐同步更新 [teamtype-edit 技能](https://github.com/utf8-coding/teamtype-wrapper/tree/main/skill/teamtype-edit)，以便识别新版程序并使用操作 ID 重试。
