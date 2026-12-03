# 户用光伏余电结算入口实验运行与验收手册

## 1. 本地直接运行（零装包）

```bash
PYTHONPATH=src python3 -m solarrebate init-db --force
PYTHONPATH=src python3 -m solarrebate status
PYTHONPATH=src python3 -m solarrebate route-rebate --query "屋顶卖电核对 余电" --at "2026-12-02T10:00:00Z"
PYTHONPATH=src python3 -m solarrebate demo-dirty
```

## 2. 本地测试验证

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
pytest -q
```

## 3. 实验层分流与冲突规则演练

```bash
# 查看实验层规则、户号入组台账与首批样本缺口投影
PYTHONPATH=src python3 -m solarrebate experiment-status

# 已入组 price_display 的户号请求冲突层 subsidy_check：回退对照组且不入组
PYTHONPATH=src python3 -m solarrebate route-rebate --query "屋顶卖电核对 余电" --zone "鲁南农网" \
  --subject-id meter-7041 --layer subsidy_check --at "2026-12-02T10:00:00Z"

# 发布新冲突规则（推进 experiment 世代），随后旧引导回执校验返回作废
PYTHONPATH=src python3 -m solarrebate configure-experiment --input rules.json
PYTHONPATH=src python3 -m solarrebate verify-receipt --receipt-id <RECEIPT_ID>
```

## 4. 容器化启动与重启持久化检查

```bash
docker compose up -d --build
curl -s http://127.0.0.1:18251/healthz
curl -s http://127.0.0.1:18251/routes
docker compose restart
curl -s http://127.0.0.1:18251/api/v1/editions
docker compose down -v --remove-orphans
```

## 5. 常见问题排查

- **409 冲突（目录发布或回滚失败）**：先请求 `GET /api/v1/editions` 获取最新 `catalog` 世代号，再填入 `expected_generation`。
- **409 陈旧回执（反馈被拒）**：词典、目录、禁售约束、遥测读数或实验层冲突规则之一发生过更新，需重新调用 `/api/v1/rebates` 获取新回执。
- **户号被冲突层排除（`SLR_LAYER_CONFLICT_EXCLUDED`）**：该户号已在同冲突域其他实验层入组，本次请求回退对照组引导；互不冲突的其他域层可正常入组。
- **首批样本缺口（`SLR_SAMPLE_SHORTFALL`）**：`GET /api/v1/experiment` 的 `sample_projection` 按户号池扣除已入组户后投影，缺口需扩充户号池或下调 `min_first_batch`。
- **SQLite 路径覆盖**：通过环境变量 `SOLARREBATE_DB_PATH` 或命令行 `--db` 指定独立数据文件路径。
