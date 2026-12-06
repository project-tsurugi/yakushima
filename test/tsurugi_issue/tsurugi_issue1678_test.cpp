/**
 * @file
 * @brief test concurrent reads during suffix expansion
 */

#include <atomic>
#include <chrono>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "test_tool.h"

#include "kvs.h"

using namespace yakushima;

namespace yakushima::testing {

class tsurugi_issue1678_test : public ::testing::Test {
public:
    static void call_once_f() {
        google::InitGoogleLogging("yakushima-test-tsurugi_issue-tsurugi_issue1678_test");
        FLAGS_stderrthreshold = 0;
    }

    void SetUp() override { init(); }

    void TearDown() override { fin(); }

private:
    static inline std::once_flag init_;
};

template <typename ValType>
static void test() {
    constexpr int rec_num{1200};
    // prepare
    std::string st{"st"};
    ASSERT_EQ(status::OK, create_storage(st));

    std::atomic<ValType> knum{rec_num};
    auto work_insert = [st, &knum, rec_num] {
        Token token{};
        ASSERT_OK(enter(token));
        for (ValType i = rec_num; i > 0; i--) {
            knum.store(i);
            char buf[10];
            snprintf(buf, 10, "%08ldA", i);
            ASSERT_OK(put(token, st, std::string_view(buf), &i, sizeof(i)));
            std::this_thread::sleep_for(std::chrono::microseconds(500));
            buf[8] = 'B';
            ASSERT_OK(put(token, st, std::string_view(buf), &i, sizeof(i)));
        }
        knum.store(0); // end
        ASSERT_OK(leave(token));
    };

    auto work_get = [st, &knum] {
        Token token{};
        ASSERT_OK(enter(token));
        while (knum.load() > 0) {
            char buf[10];
            auto i = knum.load();
            snprintf(buf, 10, "%08ldA", i);
            std::pair<ValType*, std::size_t> ret;
            auto rc = get(st, std::string_view(buf, 9), ret);
            if (rc == status::OK) {
                ASSERT_EQ(ret.second, sizeof(i));
                if constexpr (is_inlinable<ValType>()) {
                    ASSERT_EQ(reinterpret_cast<ValType>(ret.first), i); // NOLINT
                } else {
                    ASSERT_EQ(*ret.first, i);
                }
            } else {
                ASSERT_EQ(rc, status::WARN_NOT_EXIST);
            }
        }
        ASSERT_OK(leave(token));
    };

    int th_num = std::thread::hardware_concurrency();
    if (th_num == 0) { th_num = 4; }
    std::vector<std::thread> ths{};
    ths.reserve(th_num);
    ths.emplace_back(work_insert);
    for (int i = 1; i < th_num; i++) {
        ths.emplace_back(work_get);
    }
    for (auto& th : ths) {
        th.join();
    }
}

TEST_F(tsurugi_issue1678_test, test) {
    static_assert(!is_inlinable<long>());
    test<long>();
}

TEST_F(tsurugi_issue1678_test, test_inlined) {
    static_assert(is_inlinable<unsigned long>());
    test<unsigned long>();
}

} // namespace yakushima::testing
