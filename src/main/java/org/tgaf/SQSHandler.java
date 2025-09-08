package org.tgaf;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.SQSEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Scanner;
import java.util.UUID;
import java.util.stream.Collectors;

public class SQSHandler implements RequestHandler<SQSEvent, Void> {

    private static final Logger log = LoggerFactory.getLogger(SQSHandler.class);

    private static final String bucketName = "processed-files-bucket";
    private static final String sqsQueueUrl = "https://sqs.us-east-2.amazonaws.com/927588814768/fn-ln-process-status-queue"; // Replace with your SQS queue URL
    public static final String DYNAMODB_TABLE = "processed-data";

    private final S3Client s3Client = S3Client.builder().build();
    private final SqsClient sqsClient = SqsClient.builder().build();
    DynamoDbClient dynamoDbClient = DynamoDbClient.builder().build();


    /*
    The SQS eent will trigger this lambda and the event will have the records that are
    readable by the lambda function.
    from the message body get the objectKey to lookup the S3 object
    GetObjectRequest is made to S3 to get the object.
    the object is read to
     */
    @Override
    public Void handleRequest(SQSEvent event, Context context) {
        for (SQSEvent.SQSMessage message : event.getRecords()) {
            String objectKey = message.getBody();
            context.getLogger().log("Received SQS message for S3 object: " + objectKey);

            StringBuilder contentBuilder = new StringBuilder();
            try {
                // Read the file from S3
                GetObjectRequest getObjectRequest = GetObjectRequest.builder()
                                .bucket(bucketName).key(objectKey)
                                .build();
                ResponseInputStream<GetObjectResponse> s3ObjectInputStream = s3Client.getObject(getObjectRequest);
                String content = new Scanner(s3ObjectInputStream, StandardCharsets.UTF_8.name())
                        .useDelimiter("\\A")
                        .next();
                contentBuilder.append(content);

                Map<String, String> combinedData = getCombinedData(contentBuilder.toString());

                combinedData.forEach((index, fullName) -> {
                    Map<String, AttributeValue> item = new HashMap<>();
                    item.put("index", AttributeValue.builder().s(UUID.randomUUID() + "_" + index).build());
                    item.put("fullName", AttributeValue.builder()
                            .s(fullName.replaceAll("\n", "")).build());
                    PutItemRequest putItemRequest = PutItemRequest.builder().item(item).tableName(DYNAMODB_TABLE).build();

                    dynamoDbClient.putItem(putItemRequest);
                    context.getLogger().log("Saved record to DynamoDB: " + index + " -> " + contentBuilder);
                });

                context.getLogger().log("Processing complete. Deleting message from queue.");
                String receiptHandle = message.getReceiptHandle();

                DeleteMessageRequest deleteRequest = DeleteMessageRequest.builder()
                        .queueUrl(sqsQueueUrl)
                        .receiptHandle(receiptHandle)
                        .build();

                sqsClient.deleteMessage(deleteRequest);
                context.getLogger().log("Deleted message from queue.");
            } catch (S3Exception e) {
                log.error("Error reading S3 object: {}", e.awsErrorDetails().errorMessage());
            } finally {
                s3Client.close();
                dynamoDbClient.close();
                sqsClient.close();
            }
        }
        return null;
    }

    private Map<String, String> getCombinedData(String string) {
        Map<String, String> map = new HashMap<>();
        String[] elems = string.split(";");
        for(String s : elems) {
            map.put(s.split("|")[0], s.split("|")[1]);
        }
        return map;
    }


}