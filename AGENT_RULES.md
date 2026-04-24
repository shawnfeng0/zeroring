# Agent Testing Rules
1. 把所有的测试断言都使用 `ASSERT_*` 而不是 `EXPECT_*`。只要错一个数据，就意味着整体逻辑不对了，应该立即失败并排查。
2. 每次运行测试命令（如 `./build/tests/zeroring_tests`）时，都必须使用 `timeout` 命令设置超时（例如 `timeout 30 ./build/tests/zeroring_tests ...`），以免死锁导致测试卡住不返回。
