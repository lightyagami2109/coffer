package gateway

import (
	"encoding/xml"
	"net/http"
	"time"
)

// The XML namespace every S3 response uses.
const s3NS = "http://s3.amazonaws.com/doc/2006-03-01/"

// s3Error is an error the S3 protocol knows by name. Clients like the AWS
// CLI read the Code to decide what went wrong and whether to retry.
type s3Error struct {
	status int
	code   string
	msg    string
}

var (
	errNoSuchBucket      = s3Error{404, "NoSuchBucket", "The specified bucket does not exist."}
	errNoSuchKey         = s3Error{404, "NoSuchKey", "The specified key does not exist."}
	errNoSuchUpload      = s3Error{404, "NoSuchUpload", "The specified multipart upload does not exist."}
	errBucketExists      = s3Error{409, "BucketAlreadyOwnedByYou", "You already own a bucket with that name."}
	errBucketNotEmpty    = s3Error{409, "BucketNotEmpty", "The bucket you tried to delete is not empty."}
	errInvalidBucketName = s3Error{400, "InvalidBucketName", "Bucket names are 3-63 characters: lowercase letters, digits, dots and hyphens."}
	errKeyTooLong        = s3Error{400, "KeyTooLongError", "Your key is too long (the limit is 1024 bytes)."}
	errInvalidArgument   = s3Error{400, "InvalidArgument", "An argument you provided is not valid."}
	errInvalidPart       = s3Error{400, "InvalidPart", "One or more of the specified parts could not be found, or its ETag did not match."}
	errInvalidPartOrder  = s3Error{400, "InvalidPartOrder", "The list of parts was not in ascending order."}
	errEntityTooSmall    = s3Error{400, "EntityTooSmall", "Every part except the last must be at least 5 MB."}
	errMalformedXML      = s3Error{400, "MalformedXML", "The XML you provided was not well-formed."}
	errBadDigest         = s3Error{400, "BadDigest", "The checksum you specified did not match the data received."}
	errIncompleteBody    = s3Error{400, "IncompleteBody", "The request body ended before all the promised bytes arrived."}
	errInvalidRange      = s3Error{416, "InvalidRange", "The requested range is not satisfiable."}
	errMethodNotAllowed  = s3Error{405, "MethodNotAllowed", "The specified method is not allowed against this resource."}
	errNotImplemented    = s3Error{501, "NotImplemented", "Coffer does not implement this S3 feature yet."}
	errNoQuorum          = s3Error{503, "ServiceUnavailable", "Not enough storage nodes accepted the data."}
	errChunksUnavailable = s3Error{503, "ServiceUnavailable", "Part of this object's data is unavailable right now."}
	errStorageFull       = s3Error{507, "InsufficientStorage", "The storage nodes do not have enough space."}
	errInternal          = s3Error{500, "InternalError", "We encountered an internal error. Please try again."}
	errAccessDenied      = s3Error{403, "AccessDenied", "Coffer refuses requests from other web pages, and requests addressed to host names other than this machine."}
)

type errorXML struct {
	XMLName   xml.Name `xml:"Error"`
	Code      string   `xml:"Code"`
	Message   string   `xml:"Message"`
	Resource  string   `xml:"Resource"`
	RequestID string   `xml:"RequestId"`
}

func writeError(w http.ResponseWriter, r *http.Request, e s3Error) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(e.status)
	if r.Method == http.MethodHead {
		return // HEAD responses have no body
	}
	w.Write([]byte(xml.Header))
	xml.NewEncoder(w).Encode(errorXML{
		Code: e.code, Message: e.msg, Resource: r.URL.Path,
		RequestID: w.Header().Get("x-amz-request-id"),
	})
}

func writeXML(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	w.Write([]byte(xml.Header))
	xml.NewEncoder(w).Encode(v)
}

// S3 timestamps look like 2026-12-07T09:00:00.000Z.
func s3Time(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }

type ownerXML struct {
	ID          string `xml:"ID"`
	DisplayName string `xml:"DisplayName"`
}

var cofferOwner = ownerXML{ID: "coffer", DisplayName: "coffer"}

type listAllMyBucketsResult struct {
	XMLName xml.Name    `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListAllMyBucketsResult"`
	Owner   ownerXML    `xml:"Owner"`
	Buckets []bucketXML `xml:"Buckets>Bucket"`
}

type bucketXML struct {
	Name         string `xml:"Name"`
	CreationDate string `xml:"CreationDate"`
}

type contentsXML struct {
	Key          string   `xml:"Key"`
	LastModified string   `xml:"LastModified"`
	ETag         string   `xml:"ETag"`
	Size         int64    `xml:"Size"`
	StorageClass string   `xml:"StorageClass"`
	Owner        ownerXML `xml:"Owner"`
}

type prefixXML struct {
	Prefix string `xml:"Prefix"`
}

// ListObjectsV2 response.
type listV2Result struct {
	XMLName               xml.Name      `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListBucketResult"`
	Name                  string        `xml:"Name"`
	Prefix                string        `xml:"Prefix"`
	Delimiter             string        `xml:"Delimiter,omitempty"`
	MaxKeys               int           `xml:"MaxKeys"`
	EncodingType          string        `xml:"EncodingType,omitempty"`
	KeyCount              int           `xml:"KeyCount"`
	IsTruncated           bool          `xml:"IsTruncated"`
	ContinuationToken     string        `xml:"ContinuationToken,omitempty"`
	NextContinuationToken string        `xml:"NextContinuationToken,omitempty"`
	StartAfter            string        `xml:"StartAfter,omitempty"`
	Contents              []contentsXML `xml:"Contents"`
	CommonPrefixes        []prefixXML   `xml:"CommonPrefixes"`
}

// ListObjects (version 1) response.
type listV1Result struct {
	XMLName        xml.Name      `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListBucketResult"`
	Name           string        `xml:"Name"`
	Prefix         string        `xml:"Prefix"`
	Marker         string        `xml:"Marker"`
	NextMarker     string        `xml:"NextMarker,omitempty"`
	Delimiter      string        `xml:"Delimiter,omitempty"`
	MaxKeys        int           `xml:"MaxKeys"`
	EncodingType   string        `xml:"EncodingType,omitempty"`
	IsTruncated    bool          `xml:"IsTruncated"`
	Contents       []contentsXML `xml:"Contents"`
	CommonPrefixes []prefixXML   `xml:"CommonPrefixes"`
}

type locationResult struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ LocationConstraint"`
	Value   string   `xml:",chardata"`
}

type copyObjectResult struct {
	XMLName      xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ CopyObjectResult"`
	LastModified string   `xml:"LastModified"`
	ETag         string   `xml:"ETag"`
}

type copyPartResult struct {
	XMLName      xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ CopyPartResult"`
	LastModified string   `xml:"LastModified"`
	ETag         string   `xml:"ETag"`
}

type initiateUploadResult struct {
	XMLName  xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ InitiateMultipartUploadResult"`
	Bucket   string   `xml:"Bucket"`
	Key      string   `xml:"Key"`
	UploadID string   `xml:"UploadId"`
}

// The request body of CompleteMultipartUpload. A tag without a namespace
// matches the element whatever namespace the client used.
type completeUploadRequest struct {
	XMLName xml.Name `xml:"CompleteMultipartUpload"`
	Parts   []struct {
		PartNumber int    `xml:"PartNumber"`
		ETag       string `xml:"ETag"`
	} `xml:"Part"`
}

type completeUploadResult struct {
	XMLName  xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ CompleteMultipartUploadResult"`
	Location string   `xml:"Location"`
	Bucket   string   `xml:"Bucket"`
	Key      string   `xml:"Key"`
	ETag     string   `xml:"ETag"`
}

// The request body of DeleteObjects (batch delete).
type deleteRequest struct {
	XMLName xml.Name `xml:"Delete"`
	Quiet   bool     `xml:"Quiet"`
	Objects []struct {
		Key string `xml:"Key"`
	} `xml:"Object"`
}

type deleteResult struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ DeleteResult"`
	Deleted []struct {
		Key string `xml:"Key"`
	} `xml:"Deleted"`
	Errors []deleteErrorXML `xml:"Error"`
}

type deleteErrorXML struct {
	Key     string `xml:"Key"`
	Code    string `xml:"Code"`
	Message string `xml:"Message"`
}
