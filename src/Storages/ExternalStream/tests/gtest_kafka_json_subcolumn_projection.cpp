#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnObject.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromMemory.h>
#include <Processors/Executors/StreamingFormatExecutor.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/ExternalStream/Kafka/KafkaSource.h>
#include <Storages/StorageSnapshot.h>
#include <Storages/StorageValues.h>

#include <gtest/gtest.h>

using namespace DB;
using namespace DB::ExternalStream;

namespace
{

constexpr double CO_VALUE = 0.006104480269226063;
constexpr double HUMIDIY_VALUE = 55.099998474121094;

const String MESSAGE = R"({"data":{"co":0.006104480269226063,"humidiy":55.099998474121094},"device_id":"d1","ts":1.5})";

struct SnapshotFixture
{
    StoragePtr storage;
    StorageSnapshotPtr snapshot;
};

ColumnsDescription makeJsonColumns()
{
    return ColumnsDescription{
        {"data", std::make_shared<DataTypeObject>(DataTypeObject::SchemaFormat::JSON)},
        {"device_id", std::make_shared<DataTypeString>()},
        {"ts", std::make_shared<DataTypeFloat32>()},
    };
}

SnapshotFixture makeSnapshotFixture(const ColumnsDescription & columns)
{
    Block sample_block;
    for (const auto & name_type : columns.getOrdinary())
        sample_block.insert({name_type.type->createColumn(), name_type.type, name_type.name});

    auto res_block = sample_block.cloneEmpty();
    auto storage = StorageValues::create(StorageID("default", "gtest_kafka_projection"), columns, res_block);
    auto snapshot = std::make_shared<StorageSnapshot>(*storage, storage->getInMemoryMetadataPtr());
    return {.storage = std::move(storage), .snapshot = std::move(snapshot)};
}

Block makeRequestHeader(const ColumnsDescription & columns, const std::vector<String> & names)
{
    Block header;
    GetColumnsOptions options(GetColumnsOptions::All);
    options.withSubcolumns();

    for (const auto & name : names)
    {
        auto column = columns.tryGetColumn(options, name);
        if (!column)
        {
            ADD_FAILURE() << "column not found: " << name;
            continue;
        }
        header.insert({column->type->createColumn(), column->type, name});
    }
    return header;
}

struct PlannedRequest
{
    Block header;
    Block physical_header;
    std::vector<OutputColumnPlan> plans;
};

PlannedRequest makePlan(const ColumnsDescription & columns, const SnapshotFixture & fixture, const std::vector<String> & names)
{
    PlannedRequest result;
    result.header = makeRequestHeader(columns, names);
    std::vector<bool> skip_positions(result.header.columns(), false);
    planPhysicalProjection(
        result.header,
        fixture.snapshot->metadata->getSampleBlockNonMaterialized(),
        fixture.snapshot,
        skip_positions,
        result.physical_header,
        result.plans);
    return result;
}

MutableColumns parseJsonEachRow(const Block & physical_header, const ContextPtr & context, const String & message = MESSAGE)
{
    FormatSettings format_settings;
    format_settings.skip_unknown_fields = true;
    format_settings.import_nested_json = false;

    auto ctx = Context::createCopy(context);
    ctx->setSetting("input_format_parallel_parsing", false);

    ReadBufferFromMemory empty_buffer("", 0);
    auto input_format = FormatFactory::instance().getInput("JSONEachRow", empty_buffer, physical_header, ctx, 8192, format_settings);
    StreamingFormatExecutor executor(physical_header, std::move(input_format));

    ReadBufferFromMemory buffer(message.data(), message.size());
    EXPECT_EQ(executor.execute(buffer), 1U);
    return executor.getResultColumns();
}

Field fieldAt(const ColumnPtr & column, size_t row = 0)
{
    return (*column)[row];
}

void expectFloat64(const ColumnPtr & column, double expected)
{
    ASSERT_EQ(column->size(), 1U);
    auto field = fieldAt(column);
    ASSERT_TRUE(field.getType() == Field::Types::Float64);
    EXPECT_DOUBLE_EQ(field.get<Float64>(), expected);
}

}

TEST(KafkaJsonProjection, PlansDataCoAloneAsParentAndSubcolumn)
{
    tryRegisterFormats();
    auto columns = makeJsonColumns();
    auto fixture = makeSnapshotFixture(columns);
    auto planned = makePlan(columns, fixture, {"data.co"});

    ASSERT_EQ(planned.physical_header.columns(), 1U);
    EXPECT_EQ(planned.physical_header.getByPosition(0).name, "data");
    EXPECT_TRUE(planned.physical_header.getByPosition(0).type->hasDynamicSubcolumns());

    ASSERT_EQ(planned.plans.size(), 1U);
    EXPECT_TRUE(planned.plans[0].kind == OutputColumnPlan::Kind::Subcolumn);
    EXPECT_EQ(planned.plans[0].index, 0U);
    EXPECT_EQ(planned.plans[0].requested_column.name, "data.co");
    EXPECT_EQ(planned.plans[0].requested_column.getNameInStorage(), "data");
    EXPECT_EQ(planned.plans[0].requested_column.getSubcolumnName(), "co");
    EXPECT_TRUE(planned.plans[0].requested_column.isSubcolumn());
}

TEST(KafkaJsonProjection, PlansParentAndSubcolumnBothOrdersWithSharedParent)
{
    tryRegisterFormats();
    auto columns = makeJsonColumns();
    auto fixture = makeSnapshotFixture(columns);

    for (const auto & names : {std::vector<String>{"data", "data.co"}, std::vector<String>{"data.co", "data"}})
    {
        auto planned = makePlan(columns, fixture, names);
        const bool parent_first = names.front() == "data";

        ASSERT_EQ(planned.physical_header.columns(), 1U);
        EXPECT_EQ(planned.physical_header.getByPosition(0).name, "data");
        ASSERT_EQ(planned.plans.size(), 2U);

        EXPECT_TRUE(planned.plans[0].kind == (parent_first ? OutputColumnPlan::Kind::Physical : OutputColumnPlan::Kind::Subcolumn));
        EXPECT_TRUE(planned.plans[1].kind == (parent_first ? OutputColumnPlan::Kind::Subcolumn : OutputColumnPlan::Kind::Physical));
        EXPECT_EQ(planned.plans[0].index, 0U);
        EXPECT_EQ(planned.plans[1].index, 0U);

        const auto & subcolumn_plan = parent_first ? planned.plans[1] : planned.plans[0];
        EXPECT_EQ(subcolumn_plan.requested_column.name, "data.co");
        EXPECT_EQ(subcolumn_plan.requested_column.getNameInStorage(), "data");
        EXPECT_EQ(subcolumn_plan.requested_column.getSubcolumnName(), "co");
    }
}

TEST(KafkaJsonProjection, PlansMultipleSubcolumnsAndSiblingColumn)
{
    tryRegisterFormats();
    auto columns = makeJsonColumns();
    auto fixture = makeSnapshotFixture(columns);
    auto planned = makePlan(columns, fixture, {"data.co", "data.humidiy", "ts"});

    ASSERT_EQ(planned.physical_header.columns(), 2U);
    EXPECT_EQ(planned.physical_header.getByPosition(0).name, "data");
    EXPECT_EQ(planned.physical_header.getByPosition(1).name, "ts");

    ASSERT_EQ(planned.plans.size(), 3U);
    EXPECT_TRUE(planned.plans[0].kind == OutputColumnPlan::Kind::Subcolumn);
    EXPECT_EQ(planned.plans[0].index, 0U);
    EXPECT_EQ(planned.plans[0].requested_column.name, "data.co");

    EXPECT_TRUE(planned.plans[1].kind == OutputColumnPlan::Kind::Subcolumn);
    EXPECT_EQ(planned.plans[1].index, 0U);
    EXPECT_EQ(planned.plans[1].requested_column.name, "data.humidiy");

    EXPECT_TRUE(planned.plans[2].kind == OutputColumnPlan::Kind::Physical);
    EXPECT_EQ(planned.plans[2].index, 1U);
}

TEST(KafkaJsonProjection, PlansPlainColumnsAsPhysical)
{
    tryRegisterFormats();
    auto columns = makeJsonColumns();
    auto fixture = makeSnapshotFixture(columns);
    auto planned = makePlan(columns, fixture, {"device_id", "ts"});

    ASSERT_EQ(planned.physical_header.columns(), 2U);
    EXPECT_EQ(planned.physical_header.getByPosition(0).name, "device_id");
    EXPECT_EQ(planned.physical_header.getByPosition(1).name, "ts");
    ASSERT_EQ(planned.plans.size(), 2U);
    EXPECT_TRUE(planned.plans[0].kind == OutputColumnPlan::Kind::Physical);
    EXPECT_EQ(planned.plans[0].index, 0U);
    EXPECT_TRUE(planned.plans[1].kind == OutputColumnPlan::Kind::Physical);
    EXPECT_EQ(planned.plans[1].index, 1U);
}

TEST(KafkaJsonProjection, AssemblesDataCoAlone)
{
    tryRegisterFormats();
    auto context = Context::createCopy(getContext().context);
    auto columns = makeJsonColumns();
    auto fixture = makeSnapshotFixture(columns);
    auto planned = makePlan(columns, fixture, {"data.co"});

    auto physical_columns = parseJsonEachRow(planned.physical_header, context);
    auto output = assembleOutputColumns(planned.physical_header, physical_columns, MutableColumns{}, planned.plans);

    ASSERT_EQ(output.size(), 1U);
    expectFloat64(output[0], CO_VALUE);
}

TEST(KafkaJsonProjection, AssemblesParentAndSubcolumnBothOrders)
{
    tryRegisterFormats();
    auto context = Context::createCopy(getContext().context);
    auto columns = makeJsonColumns();
    auto fixture = makeSnapshotFixture(columns);

    for (const auto & names : {std::vector<String>{"data", "data.co"}, std::vector<String>{"data.co", "data"}})
    {
        auto planned = makePlan(columns, fixture, names);
        auto physical_columns = parseJsonEachRow(planned.physical_header, context);
        auto output = assembleOutputColumns(planned.physical_header, physical_columns, MutableColumns{}, planned.plans);
        const bool parent_first = names.front() == "data";

        ASSERT_EQ(output.size(), 2U);
        EXPECT_TRUE(typeid_cast<const ColumnObject *>(output[parent_first ? 0 : 1].get()) != nullptr);
        EXPECT_TRUE(typeid_cast<const ColumnDynamic *>(output[parent_first ? 1 : 0].get()) != nullptr);
        expectFloat64(output[parent_first ? 1 : 0], CO_VALUE);
    }
}

TEST(KafkaJsonProjection, AssemblesMultipleSubcolumnsAndSibling)
{
    tryRegisterFormats();
    auto context = Context::createCopy(getContext().context);
    auto columns = makeJsonColumns();
    auto fixture = makeSnapshotFixture(columns);
    auto planned = makePlan(columns, fixture, {"data.co", "data.humidiy", "ts"});

    auto physical_columns = parseJsonEachRow(planned.physical_header, context);
    auto output = assembleOutputColumns(planned.physical_header, physical_columns, MutableColumns{}, planned.plans);

    ASSERT_EQ(output.size(), 3U);
    expectFloat64(output[0], CO_VALUE);
    expectFloat64(output[1], HUMIDIY_VALUE);
    EXPECT_EQ(output[2]->size(), 1U);
}

TEST(KafkaJsonProjection, MissingPathProducesNullWithoutBreakingSiblingSubcolumn)
{
    tryRegisterFormats();
    auto context = Context::createCopy(getContext().context);
    auto columns = makeJsonColumns();
    auto fixture = makeSnapshotFixture(columns);
    auto planned = makePlan(columns, fixture, {"data.missing", "data.co"});

    ASSERT_EQ(planned.physical_header.columns(), 1U);
    auto physical_columns = parseJsonEachRow(planned.physical_header, context);
    auto output = assembleOutputColumns(planned.physical_header, physical_columns, MutableColumns{}, planned.plans);

    ASSERT_EQ(output.size(), 2U);
    EXPECT_TRUE(fieldAt(output[0]).isNull());
    expectFloat64(output[1], CO_VALUE);
}
