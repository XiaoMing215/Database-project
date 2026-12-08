# Segment RAW_V1 格式

每个 Segment 固定属于一个 shard 和一个时间窗口，窗口编号按数学向下取整计算，负时间戳正确归入前一窗口。文件不可变，按序列和时间戳编码，每个数据块最多 256 点且只含一条序列。

文件依次包含 56 字节 Header、RAW Data Blocks、Series Directory、Block Index 和 24 字节 Footer。整数按小端写入；数值保存 IEEE 754 double 原始位。Header 保存魔数、格式版本 1、shard、window、generation、点数及目录/索引偏移。Series Directory 保存每序列的块索引范围。Block Index 保存序列号、文件偏移、点数、首末时间戳以及 sum/min/max；count 即点数。Footer 重复目录和索引偏移，并包含整个文件除校验字段外的 FNV-1a 64 位校验。

读者必须校验版本、Header/Footer 偏移、文件校验、目录范围、块边界、点数和块内严格递增。编码版本后续升级需新增解码器或迁移工具，不得在原文件上修改。
