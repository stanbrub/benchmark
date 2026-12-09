/* Copyright (c) 2022-2024 Deephaven Data Labs and Patent Pending */
package io.deephaven.benchmark.tests.internal.workflow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import java.net.URI;
import java.net.URL;
import org.junit.jupiter.api.*;
import io.deephaven.benchmark.api.Bench;
import io.deephaven.benchmark.util.Filer;

/**
 * Build a directory structure like what can be seen in the deephaven-benchmark GCloud bucket. Then run the publish
 * query to generate a result table and verify the result. The goal is to test some benchmark corner cases like obsolete
 * benchmarks, new benchmarks, benchmarks a few days into the next release, etc.
 */
public class PublishTest {
    final String[] csvFileNames = {"benchmark-metrics.csv", "benchmark-platform.csv", "benchmark-results.csv"};
    final String[] stageRunIds = {"deephaven/2023-10-13/run-1bc89703ab", "deephaven/2023-10-15/run-1bd2e385a7",
            "deephaven/2023-10-16/run-1bd80a0738", "deephaven/2023-10-17/run-1bdd3080da",
            "deephaven/2023-10-21/run-1bf1cb8f1b", "deephaven/2023-10-22/run-1bf6f1a736",
            "deephaven/2023-10-23/run-1bfc184e13", "deephaven/2023-10-24/run-1c013f1353",
            "deephaven/2023-10-25/run-1c06655366", "deephaven/2023-10-26/run-1c0b8bfec6"};
    final Bench api = Bench.create(this);

    @BeforeEach
    public void setup() throws Exception {
        var baseTablesPy = resource("/io/deephaven/benchmark/run/profile/benchmark_tables.dh.py");
        var srcUri = resource("workflow.md").toString().replace("workflow.md", "it-deephaven-benchmark/nightly");
        stageRuns(srcUri, "/data/it-deephaven-benchmark/nightly", stageRunIds);
        stageFile(baseTablesPy.toString(), "/data/it-deephaven-benchmark/benchmark_tables.dh.py");
    }

    @Test
    public void verifyPublishQuery() throws Exception {
        var publishUrl = getClass().getResource("/io/deephaven/benchmark/run/profile/queries/publish.py");
        api.setName("Verify Publish Query");

        var q = getURLText(publishUrl);
        q = updateQuerySnippetSourceDirectories(q);

        api.query(q).fetchAfter("nightly_worst_score_small", table -> {
            assertEquals("""
                Benchmark|Dif7d|Rate|DifRls|Scr|Var7d|pval
                S AsOfJoin- Join On 2 Cols 1 Match|-44.5%|1.11M|-44.1%|-18.4|2.3%|0.00%
                S ReverseAsOfJoin- Join On 2 Cols 1 Match|-2.9%|1.93M|-3.2%|-1.1|2.6%|33.37%
                I AsOfJoin- Join On 2 Cols 1 Match|-1.4%|1.42M|0.3%|-0.6|2.2%|58.34%
                S WhereNotIn- 1 Filter Col|-0.4%|362M|-0.7%|-0.4|1.0%|73.17%
                S VarBy- 2 Group 160K Unique Combos Float|-0.3%|12.2M|-0.7%|-0.1|2.2%|91.97%
                S ParquetWrite- Lz4Raw Multi Col|0.9%|2.87M|1.0%|0.2|3.7%|83.29%
                S Where- 2 Filters|1.9%|991M|-1.0%|0.3|6.3%|78.17%
                S SelectDistinct- 1 Group 250 Unique Vals|0.6%|58.0M|0.7%|0.4|1.3%|67.34%
                S Vector- 5 Calcs 1M Groups Dense Data|8.4%|46.9M|2.4%|0.6|13.5%|58.14%
                S WhereOneOf- 2 Filters|7.3%|326M|9.0%|1.1|6.0%|29.73%
                I ReverseAsOfJoin- Join On 2 Cols 1 Match|2.8%|1.50M|4.0%|1.3|2.1%|24.73%
                S CumCombo- 6 Ops No Groups|3.7%|30.7M|3.9%|2.3|1.5%|5.83%""",
                    table.toCsv("|"), "Wrong worst score table results");
        }).fetchAfter("nightly_best_score_small", table -> {
            assertEquals("""
                Benchmark|Dif7d|Rate|DifRls|Scr|Var7d|pval
                S CumCombo- 6 Ops No Groups|3.7%|30.7M|3.9%|2.3|1.5%|5.83%
                I ReverseAsOfJoin- Join On 2 Cols 1 Match|2.8%|1.50M|4.0%|1.3|2.1%|24.73%
                S WhereOneOf- 2 Filters|7.3%|326M|9.0%|1.1|6.0%|29.73%
                S Vector- 5 Calcs 1M Groups Dense Data|8.4%|46.9M|2.4%|0.6|13.5%|58.14%
                S SelectDistinct- 1 Group 250 Unique Vals|0.6%|58.0M|0.7%|0.4|1.3%|67.34%
                S Where- 2 Filters|1.9%|991M|-1.0%|0.3|6.3%|78.17%
                S ParquetWrite- Lz4Raw Multi Col|0.9%|2.87M|1.0%|0.2|3.7%|83.29%
                S VarBy- 2 Group 160K Unique Combos Float|-0.3%|12.2M|-0.7%|-0.1|2.2%|91.97%
                S WhereNotIn- 1 Filter Col|-0.4%|362M|-0.7%|-0.4|1.0%|73.17%
                I AsOfJoin- Join On 2 Cols 1 Match|-1.4%|1.42M|0.3%|-0.6|2.2%|58.34%
                S ReverseAsOfJoin- Join On 2 Cols 1 Match|-2.9%|1.93M|-3.2%|-1.1|2.6%|33.37%
                S AsOfJoin- Join On 2 Cols 1 Match|-44.5%|1.11M|-44.1%|-18.4|2.3%|0.00%""",
                    table.toCsv("|"), "Wrong best score table results");
        }).execute();
        api.awaitCompletion();
    }

    @AfterEach
    public void teardown() {
        api.close();
    }

    // Change the nfs directory required for the BenchmarkDemo to data for local processing of the data
    // that was placed in the default Deephaven docker install location in test setup
    private String updateQuerySnippetSourceDirectories(String q) {
        q = q.replace(".exists('/nfs/deephaven-benchmark')", ".exists('/data/it-deephaven-benchmark')");
        return q.replace("file:///nfs", "file:///data").replace("/deephaven-benchmark", "/it-deephaven-benchmark");
    }

    private URL resource(String name) {
        return getClass().getResource(name);
    }

    private void stageRuns(String srcUri, String dstDir, String... runIds) throws Exception {
        var q = """
        import os
        os.system('rm -rf /data/it-deephaven-benchmark')
        """;
        api.query(q).execute();
        api.awaitCompletion();

        for (String runId : runIds) {
            for (String fileName : csvFileNames) {
                var relPath = '/' + runId + '/' + fileName;
                stageFile(srcUri + relPath, dstDir + relPath);
            }
        }
    }

    private void stageFile(String srcUri, String dstPath) throws Exception {
        var fileContents = getURLText(new URI(srcUri).toURL());
        var q = """
        contents = '''${fileContents}'''
        import os, sys
        os.makedirs(os.path.dirname('${dstPath}'), exist_ok=True)
        with open('${dstPath}', 'w') as f:
            f.write(contents)
        """;
        q = q.replace("${dstPath}", dstPath);
        q = q.replace("${fileContents}", fileContents);
        api.query(q).execute();
        api.awaitCompletion();
    }

    private String getURLText(URL publishUrl) {
        var text = Filer.getURLText(publishUrl);
        return text.endsWith("\n") ? text : (text + '\n');
    }

}
