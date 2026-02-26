import { S3Client, PutObjectCommand } from "@aws-sdk/client-s3";
import { getSignedUrl } from "@aws-sdk/s3-request-presigner";
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DynamoDBDocumentClient, GetCommand, UpdateCommand } from "@aws-sdk/lib-dynamodb";
import type { APIGatewayProxyEvent, APIGatewayProxyResult } from "aws-lambda";

// ── AWS clients ──────────────────────────────────────────────────────────────
const REGION = process.env.AWS_REGION ?? "us-east-1";
const s3 = new S3Client({ region: REGION });
const dynamo = DynamoDBDocumentClient.from(new DynamoDBClient({ region: REGION }));

// ── Config from environment ──────────────────────────────────────────────────
const BUCKET            = process.env.S3_BUCKET_NAME!;
const QUOTA_TABLE       = process.env.DYNAMODB_QUOTA_TABLE!;   // e.g. "VideoUploadQuota"
const MAX_FILE_SIZE_MB  = Number(process.env.MAX_FILE_SIZE_MB  ?? "2048");  // 2 GB default
const DAILY_UPLOAD_LIMIT = Number(process.env.DAILY_UPLOAD_LIMIT ?? "10");  // 10 uploads/day
const PRESIGN_TTL_SEC   = 300; // 5 minutes – enough time for the browser to start the upload

const CORS_HEADERS = {
  "Access-Control-Allow-Origin":  process.env.ALLOWED_ORIGIN ?? "*",
  "Access-Control-Allow-Headers": "Content-Type,Authorization",
  "Access-Control-Allow-Methods": "POST,OPTIONS",
  "Content-Type": "application/json",
};

// ── Types ────────────────────────────────────────────────────────────────────
interface RequestBody {
  fileName:    string;
  contentType: string;
  fileSize:    number; // bytes, sent by the browser before upload begins
}

// ── Handler ──────────────────────────────────────────────────────────────────
export const handler = async (
  event: APIGatewayProxyEvent
): Promise<APIGatewayProxyResult> => {

  // CORS pre-flight
  if (event.httpMethod === "OPTIONS") {
    return { statusCode: 204, headers: CORS_HEADERS, body: "" };
  }

  try {
    if (!BUCKET) throw new Error("S3_BUCKET_NAME env var is not set.");

    // ── 1. Parse + validate request body ─────────────────────────────────────
    if (!event.body) return error(400, "Request body is required.");

    let body: Partial<RequestBody>;
    try {
      body = JSON.parse(event.body);
    } catch {
      return error(400, "Invalid JSON in request body.");
    }

    const { fileName, contentType, fileSize } = body;

    if (!fileName || typeof fileName !== "string" || !fileName.trim()) {
      return error(400, "'fileName' is required and must be a non-empty string.");
    }
    if (!contentType || typeof contentType !== "string") {
      return error(400, "'contentType' is required.");
    }
    if (fileSize === undefined || typeof fileSize !== "number" || fileSize <= 0) {
      return error(400, "'fileSize' must be a positive number (bytes).");
    }

    // ── 2. Business rule: file size cap ───────────────────────────────────────
    const fileSizeMB = fileSize / (1024 * 1024);
    if (fileSizeMB > MAX_FILE_SIZE_MB) {
      return error(
        413,
        `File size ${fileSizeMB.toFixed(1)} MB exceeds the ${MAX_FILE_SIZE_MB} MB limit.`
      );
    }

    // ── 3. Extract Cognito user identity from API Gateway authorizer claims ───
    //    API Gateway Cognito Authorizer injects verified claims automatically;
    //    no need to decode the JWT manually – it's already been validated.
    const claims: Record<string, string> =
      (event.requestContext as any)?.authorizer?.claims ??
      (event.requestContext as any)?.authorizer ??
      {};

    const userSub: string   = claims["sub"]   ?? "";
    const userEmail: string = claims["email"] ?? "unknown";

    if (!userSub) return error(401, "Unable to identify user from JWT claims.");

    // ── 4. Business rule: daily upload limit (tracked in DynamoDB) ────────────
    if (QUOTA_TABLE) {
      const today = new Date().toISOString().slice(0, 10); // "YYYY-MM-DD" UTC
      const quotaKey = { pk: `USER#${userSub}`, sk: `DAY#${today}` };

      const quotaRecord = await dynamo.send(
        new GetCommand({ TableName: QUOTA_TABLE, Key: quotaKey })
      );
      const uploadCount: number = (quotaRecord.Item?.uploadCount as number) ?? 0;

      if (uploadCount >= DAILY_UPLOAD_LIMIT) {
        return error(
          429,
          `Daily upload limit of ${DAILY_UPLOAD_LIMIT} reached. Try again tomorrow.`
        );
      }

      // Atomically increment the counter (creates item if it doesn't exist).
      // TTL set to 48 h after midnight so DynamoDB auto-cleans old records.
      const ttl = Math.floor(Date.now() / 1000) + 48 * 3600;
      await dynamo.send(
        new UpdateCommand({
          TableName: QUOTA_TABLE,
          Key: quotaKey,
          UpdateExpression:
            "SET uploadCount = if_not_exists(uploadCount, :zero) + :one, #ttl = :ttl, email = :email",
          ExpressionAttributeNames: { "#ttl": "ttl" },
          ExpressionAttributeValues: {
            ":zero":  0,
            ":one":   1,
            ":ttl":   ttl,
            ":email": userEmail,
          },
        })
      );
    }

    // ── 5. Build a namespaced S3 key to isolate each user's uploads ───────────
    const timestamp   = Date.now();
    const safeFileName = fileName.trim().replace(/[^a-zA-Z0-9.\-_]/g, "_");
    const key = `uploads/${userSub}/${timestamp}-${safeFileName}`;

    // ── 6. Generate the presigned PUT URL ─────────────────────────────────────
    //    The browser will PUT the binary video directly to this URL;
    //    it never passes through our servers.
    const putCommand = new PutObjectCommand({
      Bucket:      BUCKET,
      Key:         key,
      ContentType: contentType,
      ContentLength: fileSize, // S3 will reject if actual upload differs
      Metadata: {
        uploadedBy: userSub,
        originalName: safeFileName,
      },
    });

    const presignedUrl = await getSignedUrl(s3, putCommand, {
      expiresIn: PRESIGN_TTL_SEC,
    });

    console.log(`[OK] user=${userSub} file=${safeFileName} size=${fileSizeMB.toFixed(2)}MB key=${key}`);

    return {
      statusCode: 200,
      headers: CORS_HEADERS,
      body: JSON.stringify({
        presignedUrl,         // browser PUTs directly here
        key,                  // S3 object key – store this for later status polling
        expiresIn: PRESIGN_TTL_SEC,
      }),
    };
  } catch (err: any) {
    console.error("Unhandled error:", err);
    return error(500, err.message ?? "Internal server error.");
  }
};

// ── Helper ───────────────────────────────────────────────────────────────────
function error(statusCode: number, message: string): APIGatewayProxyResult {
  return {
    statusCode,
    headers: CORS_HEADERS,
    body: JSON.stringify({ error: message }),
  };
}
