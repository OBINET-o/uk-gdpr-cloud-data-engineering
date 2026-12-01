package com.compliance.pipeline;

import com.google.api.gax.rpc.ApiException;
import com.google.api.gax.rpc.StatusCode;
import com.google.api.services.bigquery.model.TableRow;
import com.google.cloud.dlp.v2.DlpServiceClient;
import com.google.privacy.dlp.v2.ContentItem;
import com.google.privacy.dlp.v2.CustomInfoType;
import com.google.privacy.dlp.v2.CustomInfoType.Regex;
import com.google.privacy.dlp.v2.DeidentifyConfig;
import com.google.privacy.dlp.v2.DeidentifyContentRequest;
import com.google.privacy.dlp.v2.DeidentifyContentResponse;
import com.google.privacy.dlp.v2.InfoType;
import com.google.privacy.dlp.v2.InfoTypeTransformations;
import com.google.privacy.dlp.v2.InspectConfig;
import com.google.privacy.dlp.v2.LocationName;
import com.google.privacy.dlp.v2.PrimitiveTransformation;
import com.google.privacy.dlp.v2.ReplaceValueConfig;
import com.google.privacy.dlp.v2.Value;

import java.util.ArrayList;
import java.util.List;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Filter;
import org.apache.beam.sdk.transforms.GroupIntoBatches;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.WithKeys;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.json.JSONObject;

public class ScalableComplianceEngine {

    private static final String PROJECT_ID = "your-gcp-project-id";
    private static final String LOCATION = "europe-west2";

    // Read all 100 x 10,000-record files.
    private static final String INPUT_PATTERN =
            "gs://uk-compliance-raw-landing-your-gcp-project-id/"
                    + "stream_inflow/batch_*.json";

    private static final String QUARANTINE_OUTPUT =
            "gs://uk-compliance-quarantine-your-gcp-project-id/"
                    + "forensic-logs/million-row/quarantine";

    private static final String BIGQUERY_TABLE =
            "your-gcp-project-id:"
                    + "security_governance_warehouse."
                    + "customer_ledger";

    private static final String REDACTED_VALUE =
            "[REDACTED_UK_IDENTIFIER]";

    /*
     * Each record has three target identifiers.
     * 500 rows per DLP request gives at most about 1,500 target findings
     * and keeps the request comfortably below the API content-size limit
     * for these small synthetic records.
     */
    private static final long DLP_BATCH_SIZE = 500L;

    // Shard batches so the Dataflow runner can process several batches in parallel.
    private static final int DLP_SHARDS = 20;

    public static class PrintCountFn extends DoFn<Long, Long> {

        private final String label;

        public PrintCountFn(String label) {
            this.label = label;
        }

        @ProcessElement
        public void processElement(
                @Element Long count,
                OutputReceiver<Long> out) {

            System.out.println(label + count);
            out.output(count);
        }
    }

    // One DLP request handles a batch of records rather than one request per row.
    public static class RedactBatchFn
            extends DoFn<KV<Integer, Iterable<String>>, String> {

        private transient DlpServiceClient dlpClient;

        @Setup
        public void setup() throws Exception {
            dlpClient = DlpServiceClient.create();
        }

        @Teardown
        public void teardown() {
            if (dlpClient != null) {
                dlpClient.close();
            }
        }

        private DeidentifyContentResponse callDlpWithRetry(
                DeidentifyContentRequest request) throws Exception {

            long backoffMillis = 1000L;

            for (int attempt = 1; attempt <= 6; attempt++) {
                try {
                    return dlpClient.deidentifyContent(request);
                } catch (ApiException e) {

                    StatusCode.Code code =
                            e.getStatusCode().getCode();

                    boolean retryable =
                            code == StatusCode.Code.RESOURCE_EXHAUSTED
                                    || code == StatusCode.Code.UNAVAILABLE
                                    || code == StatusCode.Code.DEADLINE_EXCEEDED;

                    if (!retryable || attempt == 6) {
                        throw e;
                    }

                    System.err.println(
                            "DLP retryable error "
                                    + code
                                    + " on attempt "
                                    + attempt
                                    + "; sleeping "
                                    + backoffMillis
                                    + " ms"
                    );

                    Thread.sleep(backoffMillis);
                    backoffMillis =
                            Math.min(
                                    backoffMillis * 2,
                                    30000L
                            );
                }
            }

            throw new IllegalStateException(
                    "DLP retry loop ended unexpectedly"
            );
        }

        @ProcessElement
        public void processElement(
                @Element KV<Integer, Iterable<String>> batch,
                OutputReceiver<String> out) throws Exception {

            List<JSONObject> originalRecords = new ArrayList<>();
            List<String> piiLines = new ArrayList<>();

            for (String input : batch.getValue()) {
                JSONObject record = new JSONObject(input);
                originalRecords.add(record);

                JSONObject piiOnly = new JSONObject();
                piiOnly.put(
                        "national_insurance_number",
                        record.optString(
                                "national_insurance_number",
                                ""
                        )
                );
                piiOnly.put(
                        "passport_id",
                        record.optString(
                                "passport_id",
                                ""
                        )
                );
                piiOnly.put(
                        "nhs_number",
                        record.optString(
                                "nhs_number",
                                ""
                        )
                );

                piiLines.add(piiOnly.toString());
            }

            if (originalRecords.isEmpty()) {
                return;
            }

            InfoType niInfoType =
                    InfoType.newBuilder()
                            .setName("SYNTHETIC_UK_NINO")
                            .build();

            CustomInfoType customNinoDetector =
                    CustomInfoType.newBuilder()
                            .setInfoType(niInfoType)
                            .setRegex(
                                    Regex.newBuilder()
                                            .setPattern(
                                                    "[A-Z]{2}[0-9]{6}[A-D]"
                                            )
                            )
                            .build();

            InfoType passportInfoType =
                    InfoType.newBuilder()
                            .setName("SYNTHETIC_UK_PASSPORT")
                            .build();

            CustomInfoType customPassportDetector =
                    CustomInfoType.newBuilder()
                            .setInfoType(passportInfoType)
                            .setRegex(
                                    Regex.newBuilder()
                                            .setPattern("[0-9]{9}")
                            )
                            .build();

            InfoType nhsInfoType =
                    InfoType.newBuilder()
                            .setName("SYNTHETIC_UK_NHS_NUMBER")
                            .build();

            CustomInfoType customNhsDetector =
                    CustomInfoType.newBuilder()
                            .setInfoType(nhsInfoType)
                            .setRegex(
                                    Regex.newBuilder()
                                            .setPattern(
                                                    "[0-9]{3} [0-9]{3} [0-9]{4}"
                                            )
                            )
                            .build();

            InspectConfig inspectConfig =
                    InspectConfig.newBuilder()
                            .addCustomInfoTypes(customNinoDetector)
                            .addCustomInfoTypes(customPassportDetector)
                            .addCustomInfoTypes(customNhsDetector)
                            .build();

            ReplaceValueConfig replaceConfig =
                    ReplaceValueConfig.newBuilder()
                            .setNewValue(
                                    Value.newBuilder()
                                            .setStringValue(REDACTED_VALUE)
                                            .build()
                            )
                            .build();

            PrimitiveTransformation primitiveTransformation =
                    PrimitiveTransformation.newBuilder()
                            .setReplaceConfig(replaceConfig)
                            .build();

            InfoTypeTransformations.InfoTypeTransformation transformation =
                    InfoTypeTransformations.InfoTypeTransformation
                            .newBuilder()
                            .addInfoTypes(niInfoType)
                            .addInfoTypes(passportInfoType)
                            .addInfoTypes(nhsInfoType)
                            .setPrimitiveTransformation(
                                    primitiveTransformation
                            )
                            .build();

            DeidentifyConfig deidentifyConfig =
                    DeidentifyConfig.newBuilder()
                            .setInfoTypeTransformations(
                                    InfoTypeTransformations.newBuilder()
                                            .addTransformations(
                                                    transformation
                                            )
                            )
                            .build();

            // Newline-delimited JSON keeps one redacted line per original row.
            String piiPayload = String.join("\n", piiLines);

            ContentItem item =
                    ContentItem.newBuilder()
                            .setValue(piiPayload)
                            .build();

            DeidentifyContentRequest request =
                    DeidentifyContentRequest.newBuilder()
                            .setParent(
                                    LocationName.of(
                                            PROJECT_ID,
                                            LOCATION
                                    ).toString()
                            )
                            .setInspectConfig(inspectConfig)
                            .setDeidentifyConfig(deidentifyConfig)
                            .setItem(item)
                            .build();

            DeidentifyContentResponse response =
                    callDlpWithRetry(request);

            String cleanedPayload =
                    response.getItem().getValue();

            String[] redactedLines =
                    cleanedPayload.split("\\R", -1);

            if (redactedLines.length != originalRecords.size()) {
                throw new IllegalStateException(
                        "DLP batch line-count mismatch: expected "
                                + originalRecords.size()
                                + " but received "
                                + redactedLines.length
                );
            }

            for (int i = 0; i < originalRecords.size(); i++) {

                JSONObject original =
                        originalRecords.get(i);

                JSONObject redactedPii =
                        new JSONObject(redactedLines[i]);

                original.put(
                        "national_insurance_number",
                        redactedPii.optString(
                                "national_insurance_number",
                                original.optString(
                                        "national_insurance_number",
                                        ""
                                )
                        )
                );

                original.put(
                        "passport_id",
                        redactedPii.optString(
                                "passport_id",
                                original.optString(
                                        "passport_id",
                                        ""
                                )
                        )
                );

                original.put(
                        "nhs_number",
                        redactedPii.optString(
                                "nhs_number",
                                original.optString(
                                        "nhs_number",
                                        ""
                                )
                        )
                );

                out.output(original.toString());
            }
        }
    }

    // Only the deliberately toxic payload is quarantined.
    // Regional values remain in BigQuery for the row-level-security test.
    private static boolean isPolicyViolation(String record) {

        JSONObject obj = new JSONObject(record);

        String niNumber =
                obj.optString(
                        "national_insurance_number",
                        ""
                );

        return niNumber.contains(
                "toxic_injection_payload"
        );
    }

    public static void main(String[] args) {

        PipelineOptions options =
                PipelineOptionsFactory.fromArgs(args)
                        .withValidation()
                        .create();

        Pipeline pipeline =
                Pipeline.create(options);

        PCollection<String> inputRecords =
                pipeline.apply(
                        "ReadOneMillionRows",
                        TextIO.read().from(INPUT_PATTERN)
                );

        PCollection<String> violations =
                inputRecords.apply(
                        "PolicyViolationCheck",
                        Filter.by(
                                ScalableComplianceEngine
                                        ::isPolicyViolation
                        )
                );

        PCollection<String> compliant =
                inputRecords.apply(
                        "PolicyCompliantCheck",
                        Filter.by(
                                record ->
                                        !isPolicyViolation(record)
                        )
                );

        inputRecords
                .apply(
                        "CountInput",
                        Count.globally()
                )
                .apply(
                        "PrintInputCount",
                        ParDo.of(
                                new PrintCountFn(
                                        "TOTAL_INPUT = "
                                )
                        )
                );

        violations
                .apply(
                        "CountViolations",
                        Count.globally()
                )
                .apply(
                        "PrintViolationCount",
                        ParDo.of(
                                new PrintCountFn(
                                        "POLICY_VIOLATIONS = "
                                )
                        )
                );

        compliant
                .apply(
                        "CountCompliant",
                        Count.globally()
                )
                .apply(
                        "PrintCompliantCount",
                        ParDo.of(
                                new PrintCountFn(
                                        "COMPLIANT = "
                                )
                        )
                );

        violations.apply(
                "WriteViolationsToQuarantine",
                TextIO.write()
                        .to(QUARANTINE_OUTPUT)
                        .withSuffix(".json")
        );

        PCollection<KV<Integer, String>> keyedForBatching =
                compliant.apply(
                        "AssignDlpShard",
                        WithKeys.of(
                                record ->
                                        Math.floorMod(
                                                record.hashCode(),
                                                DLP_SHARDS
                                        )
                        )
                );

        keyedForBatching.setCoder(
                KvCoder.of(
                        VarIntCoder.of(),
                        StringUtf8Coder.of()
                )
        );

        PCollection<KV<Integer, Iterable<String>>> batches =
                keyedForBatching.apply(
                        "GroupIntoDlpBatches",
                        GroupIntoBatches
                                .<Integer, String>ofSize(
                                        DLP_BATCH_SIZE
                                )
                );

        PCollection<String> sanitized =
                batches.apply(
                        "BatchSensitiveDataRedaction",
                        ParDo.of(
                                new RedactBatchFn()
                        )
                );

        sanitized
                .apply(
                        "CountSanitized",
                        Count.globally()
                )
                .apply(
                        "PrintSanitizedCount",
                        ParDo.of(
                                new PrintCountFn(
                                        "SANITIZED_RECORDS = "
                                )
                        )
                );

        sanitized.apply(
                "WriteSanitizedToBigQuery",
                BigQueryIO.<String>write()
                        .to(BIGQUERY_TABLE)
                        .withFormatFunction(
                                jsonString -> {

                                    JSONObject obj =
                                            new JSONObject(
                                                    jsonString
                                            );

                                    TableRow row =
                                            new TableRow();

                                    row.set(
                                            "transaction_id",
                                            obj.getString(
                                                    "transaction_id"
                                            )
                                    );

                                    row.set(
                                            "user_name",
                                            obj.getString(
                                                    "user_name"
                                            )
                                    );

                                    row.set(
                                            "national_insurance_number",
                                            obj.getString(
                                                    "national_insurance_number"
                                            )
                                    );

                                    row.set(
                                            "passport_id",
                                            obj.getString(
                                                    "passport_id"
                                            )
                                    );

                                    row.set(
                                            "nhs_number",
                                            obj.getString(
                                                    "nhs_number"
                                            )
                                    );

                                    row.set(
                                            "regional_consent_boundary",
                                            obj.getString(
                                                    "regional_consent_boundary"
                                            )
                                    );

                                    return row;
                                }
                        )
                        .withCreateDisposition(
                                BigQueryIO.Write
                                        .CreateDisposition
                                        .CREATE_NEVER
                        )
                        .withWriteDisposition(
                                BigQueryIO.Write
                                        .WriteDisposition
                                        .WRITE_APPEND
                        )
                        .withMethod(
                                BigQueryIO.Write.Method
                                        .STORAGE_WRITE_API
                        )
        );

        pipeline.run().waitUntilFinish();
    }
}