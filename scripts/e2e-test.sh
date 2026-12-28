#!/bin/bash
# E2E测试一键脚本
# 使用方式：./scripts/e2e-test.sh [--skip-docker] [--only <test-class>]
#
# 前置条件：
# - Docker已安装并运行
# - JDK 21+
# - 本机9092和3306端口未被占用（或通过环境变量指定其他地址）

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
DOCKER_COMPOSE_FILE="$PROJECT_DIR/docker/docker-compose-e2e.yml"

SKIP_DOCKER=false
TEST_FILTER=""

# 解析参数
while [[ $# -gt 0 ]]; do
    case $1 in
        --skip-docker)
            SKIP_DOCKER=true
            shift
            ;;
        --only)
            TEST_FILTER="--tests \"$2\""
            shift 2
            ;;
        --help)
            echo "Usage: $0 [--skip-docker] [--only <test-class>]"
            echo "  --skip-docker   Skip Docker infrastructure startup (assume Kafka/MySQL already running)"
            echo "  --only <test>   Run only specific test class (e.g. *.MqttToKafkaE2eTest)"
            exit 0
            ;;
        *)
            echo "Unknown option: $1"
            exit 1
            ;;
    esac
done

echo "======================================"
echo "  Taiyi MQTT Broker E2E Test Runner"
echo "======================================"
echo ""

# Step 1: 启动Docker基础设施
if [ "$SKIP_DOCKER" = false ]; then
    echo "[1/5] Starting Docker infrastructure (Kafka + MySQL)..."
    docker-compose -f "$DOCKER_COMPOSE_FILE" up -d

    echo "[1/5] Waiting for services to be healthy..."
    # 等待Kafka就绪
    echo "  Waiting for Kafka..."
    for i in $(seq 1 30); do
        if docker exec e2e-kafka kafka-topics --bootstrap-server localhost:9092 --list > /dev/null 2>&1; then
            echo "  Kafka is ready!"
            break
        fi
        if [ $i -eq 30 ]; then
            echo "  ERROR: Kafka failed to start within 60 seconds"
            exit 1
        fi
        sleep 2
    done

    # 等待MySQL就绪
    echo "  Waiting for MySQL..."
    for i in $(seq 1 30); do
        if docker exec e2e-mysql mysqladmin ping -h localhost -u root -ppassword > /dev/null 2>&1; then
            echo "  MySQL is ready!"
            break
        fi
        if [ $i -eq 30 ]; then
            echo "  ERROR: MySQL failed to start within 60 seconds"
            exit 1
        fi
        sleep 2
    done
else
    echo "[1/5] Skipping Docker startup (--skip-docker)"
fi

echo ""

# Step 2: 编译项目
echo "[2/5] Compiling project..."
cd "$PROJECT_DIR"
./gradlew compileTestKotlin --quiet
echo "  Compilation successful!"
echo ""

# Step 3: 运行E2E测试
echo "[3/5] Running E2E tests..."
if [ -n "$TEST_FILTER" ]; then
    eval "./gradlew e2eTest $TEST_FILTER"
else
    ./gradlew e2eTest
fi
TEST_EXIT_CODE=$?
echo ""

# Step 4: 报告结果
if [ $TEST_EXIT_CODE -eq 0 ]; then
    echo "[4/5] E2E tests PASSED!"
else
    echo "[4/5] E2E tests FAILED (exit code: $TEST_EXIT_CODE)"
fi
echo ""

# Step 5: 清理Docker（可选）
if [ "$SKIP_DOCKER" = false ]; then
    echo "[5/5] Cleaning up Docker containers..."
    read -p "Stop Docker containers? [y/N] " -n 1 -r
    echo
    if [[ $REPLY =~ ^[Yy]$ ]]; then
        docker-compose -f "$DOCKER_COMPOSE_FILE" down
        echo "  Docker containers stopped."
    else
        echo "  Docker containers left running."
    fi
else
    echo "[5/5] No Docker cleanup needed."
fi

exit $TEST_EXIT_CODE
