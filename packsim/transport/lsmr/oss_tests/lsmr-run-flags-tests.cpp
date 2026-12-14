/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the BSD-style license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "packsim/transport/lsmr/lsmr-run-flags.h"

#include <cstdint>
#include <stdexcept>
#include <string>

#include <gflags/gflags.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

// Stand-ins for the libsoftmetaroce flags these cases use, with lsmr's names,
// so that the cases do not depend on lsmr's own defaults and validators. The
// test binary does not link libsoftmetaroce.
DEFINE_uint32(libsoftmetaroce_min_rto_us, 10000, "A stand-in.");
DEFINE_int32(libsoftmetaroce_min_qwnd, 1, "A stand-in.");
DEFINE_uint32(libsoftmetaroce_qp_teardown_log_limit, 10, "A stand-in.");
DEFINE_int32(libsoftmetaroce_txflows, 8, "A stand-in.");
// A stand-in whose validator accepts only "immediate" and "never".
DEFINE_string(
    libsoftmetaroce_sack_retransmission_mode,
    "immediate",
    "A stand-in.");
DEFINE_validator(
    libsoftmetaroce_sack_retransmission_mode,
    [](const char* /* flagName */, const std::string& value) {
      return value == "immediate" || value == "never";
    });
// A stand-in for the former name of libsoftmetaroce_modifier_config, which
// lsmr still accepts.
DEFINE_string(modifier_config, "", "A stand-in.");
// A flag of other code, which apply() leaves alone.
DEFINE_uint32(lsmr_run_flags_test_other, 1, "Not an lsmr flag.");

using ::testing::AllOf;
using ::testing::HasSubstr;
using ::testing::ThrowsMessage;

namespace packsim::lsmr {

namespace {

constexpr char kMinRto[] = "libsoftmetaroce_min_rto_us";
constexpr char kMinQwnd[] = "libsoftmetaroce_min_qwnd";
constexpr char kTxFlows[] = "libsoftmetaroce_txflows";

std::string flagValue(const char* name) {
  return gflags::GetCommandLineFlagInfoOrDie(name).current_value;
}

// Whether gflags reports that nothing has set a flag.
bool isUnset(const char* name) {
  return gflags::GetCommandLineFlagInfoOrDie(name).is_default;
}

// Restores every flag after each case, as a process that runs several
// simulations must between them.
class LsmrRunFlagsTest : public ::testing::Test {
 private:
  const gflags::FlagSaver flagSaver_;
};

} // namespace

TEST_F(LsmrRunFlagsTest, TheFirstTransportOfARunWritesItsValues) {
  const LsmrRunFlags::Run run = LsmrRunFlags::apply({{kMinRto, "1000"}});

  EXPECT_EQ(flagValue(kMinRto), "1000") << "the run's value reaches lsmr";
  EXPECT_FALSE(isUnset(kMinRto))
      << "lsmr sees the flag as set, as from a command line";
}

TEST_F(LsmrRunFlagsTest, ALaterTransportOfTheRunSharesItsValues) {
  const LsmrRunFlags::Run first = LsmrRunFlags::apply({{kMinRto, "1000"}});

  const LsmrRunFlags::Run second = LsmrRunFlags::apply({{kMinRto, "1000"}});

  EXPECT_EQ(second, first) << "both transports hold the run's one record";
}

TEST_F(LsmrRunFlagsTest, ALaterTransportThatAsksForOtherValuesIsRefused) {
  const LsmrRunFlags::Run first = LsmrRunFlags::apply({{kMinRto, "1000"}});

  EXPECT_THAT(
      [] { (void)LsmrRunFlags::apply({{kMinRto, "2000"}}); },
      ThrowsMessage<std::invalid_argument>(AllOf(
          HasSubstr(kMinRto),
          HasSubstr("sets it to '1000'"),
          HasSubstr("sets it to '2000'"))))
      << "gflags are global to the process, so every lsmr NIC of a run must "
         "read the same values";
  EXPECT_EQ(flagValue(kMinRto), "1000") << "the run's value stays";
}

TEST_F(LsmrRunFlagsTest, AFlagThatTheRunLeavesUnsetMustBeUnset) {
  gflags::SetCommandLineOption(kMinQwnd, "2");

  EXPECT_THAT(
      [] { (void)LsmrRunFlags::apply({{kMinRto, "1000"}}); },
      ThrowsMessage<std::invalid_argument>(HasSubstr(
          "libsoftmetaroce's flag libsoftmetaroce_min_qwnd is set to '2'")))
      << "a flag set outside the run's config would reach lsmr without the "
         "config recording it";
  EXPECT_TRUE(isUnset(kMinRto)) << "the refused run wrote nothing";
}

TEST_F(LsmrRunFlagsTest, AFlagThatTheRunSetsMayAlreadyBeSet) {
  gflags::SetCommandLineOption(kMinRto, "5000");

  const LsmrRunFlags::Run run = LsmrRunFlags::apply({{kMinRto, "1000"}});

  EXPECT_EQ(flagValue(kMinRto), "1000") << "the run's value replaces it";
}

TEST_F(LsmrRunFlagsTest, ADiagnosticFlagMayBeSetOutsideTheConfig) {
  gflags::SetCommandLineOption("libsoftmetaroce_qp_teardown_log_limit", "3");

  EXPECT_NO_THROW((void)LsmrRunFlags::apply({{kMinRto, "1000"}}))
      << "a flag that changes only what lsmr logs changes no simulated result";
}

TEST_F(LsmrRunFlagsTest, TheModifierConfigUnderItsFormerNameMustBeUnset) {
  gflags::SetCommandLineOption("modifier_config", "drop:1");

  EXPECT_THAT(
      [] { (void)LsmrRunFlags::apply({{kMinRto, "1000"}}); },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("libsoftmetaroce's flag modifier_config is set")))
      << "lsmr reads the flag under its former name too";
}

TEST_F(LsmrRunFlagsTest, AFlagOfOtherCodeMayBeSet) {
  gflags::SetCommandLineOption("lsmr_run_flags_test_other", "2");

  EXPECT_NO_THROW((void)LsmrRunFlags::apply({{kMinRto, "1000"}}))
      << "only lsmr's flags must come from the run's config";
}

TEST_F(LsmrRunFlagsTest, TheNextRunWritesItsOwnValuesAndKeepsTheFlagsSet) {
  LsmrRunFlags::Run first = LsmrRunFlags::apply({{kMinRto, "1000"}});
  first.reset();
  EXPECT_EQ(flagValue(kMinRto), "1000")
      << "the flags keep their values once the run ends";

  const LsmrRunFlags::Run second = LsmrRunFlags::apply({{kMinRto, "2000"}});

  EXPECT_EQ(flagValue(kMinRto), "2000") << "the next run writes its own value";
}

TEST_F(LsmrRunFlagsTest, AFlagThatAnEarlierRunSetMustBeSetAgainOrRestored) {
  LsmrRunFlags::Run first = LsmrRunFlags::apply({{kMinQwnd, "2"}});
  first.reset();

  EXPECT_THAT(
      [] { (void)LsmrRunFlags::apply({{kMinRto, "1000"}}); },
      ThrowsMessage<std::invalid_argument>(AllOf(
          HasSubstr("libsoftmetaroce_min_qwnd is set to '2'"),
          HasSubstr("FlagSaver"))))
      << "lsmr would otherwise read the earlier run's value";
}

TEST_F(LsmrRunFlagsTest, AValueThatLsmrRejectsIsRefusedAndChangesNoFlag) {
  EXPECT_THAT(
      [] {
        (void)LsmrRunFlags::apply(
            {{kMinRto, "1000"},
             {"libsoftmetaroce_sack_retransmission_mode", "sometimes"}});
      },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("does not accept the value 'sometimes'")))
      << "the flag's validator accepts no such mode";
  EXPECT_TRUE(isUnset(kMinRto))
      << "a flag that sorts before the refused one is not written either";
}

TEST_F(LsmrRunFlagsTest, AnUnknownFlagIsRefused) {
  EXPECT_THAT(
      [] {
        (void)LsmrRunFlags::apply({{"libsoftmetaroce_no_such_flag", "1"}});
      },
      ThrowsMessage<std::invalid_argument>(
          HasSubstr("has no flag libsoftmetaroce_no_such_flag")));
}

TEST_F(LsmrRunFlagsTest, FlowCountsThatLsmrHasNotReadMayChange) {
  {
    const gflags::FlagSaver firstRunFlags;
    const LsmrRunFlags::Run first = LsmrRunFlags::apply({{kTxFlows, "16"}});
  }

  EXPECT_NO_THROW((void)LsmrRunFlags::apply({}))
      << "a run that moved no queue pair to RTR left lsmr's flow counts unread";
}

} // namespace packsim::lsmr
