# M-GPT 淘宝对照实验

使用天池 UserBehavior 数据。训练使用 2017 年 12 月 2 日之前的行为，测试查询来自 12 月 2–3 日（北京时间）。M-GPT 默认训练 6 轮，batch size 为 64，掩码比例为 0.2，最多输入 199 条历史行为及 1 个预测位置。

从项目根目录运行以下命令。数据预处理依赖系统的 `libxxhash`，用于复现原项目的 Spark 查询抽样。训练默认使用 CUDA，请在环境中安装互相匹配且支持本机 GPU 的 PyTorch 和 torchvision 版本。

```bash
conda create -n taobao-mgpt python=3.11 -y
conda activate taobao-mgpt
python -m pip install -r mgpt/requirements.txt

git clone https://github.com/chuanhe1999/MGPT.git artifacts/mgpt-upstream
git -C artifacts/mgpt-upstream checkout --detach c95bd24fab048c16f4480ddd4c07471b485eeabf
git -C artifacts/mgpt-upstream apply ../../mgpt/upstream.patch

python mgpt/prepare.py /path/to/UserBehavior.csv.zip artifacts/mgpt-data
python mgpt/train.py --data artifacts/mgpt-data --output artifacts/mgpt-model
```

## 两套评测

- **热度抽样。** 使用仅有一件可评分购买商品、且该商品未被近期购买规则排除的两小时查询。每次用该商品和按训练期交互频次加权抽出的 279 件负样本排名，遇到排除项时从其余可用商品补齐。报告 5 次抽样的 HR@10 和 NDCG@10 以及均值。
- **ItemCF 融合候选池。** 读取原项目测试输出的 `queries` Parquet 目录或对应的 JSONL，使用 `algorithm=full` 的候选商品和 CatBoost 排序。两模型共享 M-GPT 目录内的候选，报告 HR@10、Recall@10 和 NDCG@10。

```bash
python mgpt/evaluate_popularity.py --data artifacts/mgpt-data \
  --checkpoint artifacts/mgpt-model/best.pt --output artifacts/mgpt-popularity

python mgpt/evaluate_fusion.py /path/to/test/queries --data artifacts/mgpt-data \
  --checkpoint artifacts/mgpt-model/best.pt --output artifacts/mgpt-fusion
```
