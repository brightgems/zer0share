"""`python -m zer0share <cmd>` 入口。

存在的理由: `python -m zer0share.cli <cmd>` 依赖 cli.py 结尾的
`if __name__ == "__main__": cli()`, 历史上该守卫缺失导致 cron 静默空跑
(exit 0 / 零输出) 七天。本文件提供不依赖守卫的稳定入口:
两种 -m 写法都可用, 任一失效都还有另一个。
"""
from zer0share.cli import cli

if __name__ == "__main__":
    cli()