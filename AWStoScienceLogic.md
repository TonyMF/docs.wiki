//
// Date Last Modified: November 10, 2020
// Modified by: TM
// Comments: This javascript receives json events from AWS CloudWatch Event rules, formats the data
// based on the type of event and then forwards the event to
// Sciencelogic.  The event is posted to a device id based on the service naming convention
// created in the slDidLookup environmenal variable in Environmental in the lambda.
// Only severity 0 (Critical) and 1 (Error) alerts are forwarded to Sciencelogic.
// Modifications:
// 1. Added function to process CloudWatch Metric Alarms
// 2. Added function for "EventSource"
// 3. Updated SNS Events.  Added Event Policy 17764
// 4. Event Policy 17605 For CloudWatch Alarms
// 5. Customized for CloudWatch Alarms
const http = require('http');
exports.handler = async (event, context, callback) => {
console.log('AWS lambda function received an event');
// Functions
//
//
// This function determines which Sciencelogic Device ID to assign the alert to
//
var supportGroup_did = function (alert_Rule) {
    console.log('Alert Rule passed is '+ alert_Rule);
    var defDid = 'defaultDid';
    var sl_did_lookupStr = process.env.slDidLookup;
    console.log('slDidLookup' + sl_did_lookupStr);
    var sl_did_lookup = JSON.parse(sl_did_lookupStr);
    var alert_string = alert_Rule.substr(0,12);
    console.log('Alert Rule String is ' + alert_string);
    var alert_loc = sl_did_lookupStr.search(alert_string);
    var alert_assignee_did = sl_did_lookup[alert_string];
      if (alert_assignee_did == null) {
          var alert_assignee_did = sl_did_lookup[defDid];
      }
        console.log('Returning event source assignee did of '+ alert_assignee_did);
        return(alert_assignee_did);             
};
//
// Function to get New York Time
var get_timestamp = function(estTime) {
    var options = { timeZone: "America/New_York"}, // you have to know that New York in EST
    estTime = new Date();
    var eastTime = estTime.toLocaleString("en-US", options);
    var eastTimeSplit = eastTime.split(" ");
    var eDate =  eastTimeSplit[0];
    var e_timestamp = eDate + eastTimeSplit[1] + eastTimeSplit[2];
    var f_timestamp = e_timestamp.replace(/\//g,":");
    var f_timestamp = f_timestamp.replace(/\,/g,".");
    console.log(f_timestamp);
    return(f_timestamp);
};
//
// Fynction to process CloudWatch Events 1 CloudWatch Metric Alarms go through here also
var prcAWSevent = function (alertData) {
       console.log('Entering prcAWSevent processing  AWS EventSource');
       console.log(alertData);
        var alertData1 = alertData;  
        var az_alert = JSON.parse(alertData1);
// AWS event data
        var e_Records = az_alert["Records"];
        var e_EventSource = az_alert["Records"][0]["EventSource"];
        var e_EventVersion = az_alert["Records"][0]["EventVersion"];
        var e_EventSubscriptionArn = az_alert["Records"][0]["EventSubscriptionArn"];
        var e_Sns = az_alert["Records"][0]["Sns"];
        var e_SnsType = az_alert["Records"][0]["Sns"]["Type"];
        var e_SnsMessageId = az_alert["Records"][0]["Sns"]["MessageId"];
        var e_SnsTopicArn = az_alert["Records"][0]["Sns"]["TopicArn"];
        var e_SnsSubject = az_alert["Records"][0]["Sns"]["Subject"];
        var e_SnsMessage = az_alert["Records"][0]["Sns"]["Message"];
        var e_SnsMessageStr = JSON.stringify(e_SnsMessage);
        var e_SnsMessageconfigurationItemDiff = e_SnsMessage["configurationItemDiff"];
        var e_SnsTimestamp = az_alert["Records"][0]["Sns"]["Timestamp"];
        var e_SnsSignatureVersion = az_alert["Records"][0]["Sns"]["SignatureVersion"];
        var e_SnsSignature = az_alert["Records"][0]["Sns"]["Signature"];
        var e_SnsSigningCertUrl = az_alert["Records"][0]["Sns"]["SigningCertUrl"];
        var e_SnsUnsubscribeUrl = az_alert["Records"][0]["Sns"]["UnsubscribeUrl"];
        var e_SnsMessageAttributes = az_alert["Records"][0]["Sns"]["MessageAttributes"];
        var outMessage = e_SnsMessage;
//        var outMessage = JSON.stringify(e_SnsMessage);
//  Check if DMS alert
    var num15 = e_SnsTopicArn.search(':DMS-');
    if (num15 >= 0) {
        var p_Message = JSON.parse(e_SnsMessage);
        var s_EventSource = p_Message["Event Source"];
        var s_EventTime = p_Message["Event Time"];
        var s_IdentifierLink = p_Message["Identifier Link"];
        var s_EventId = p_Message["Event ID"];
        var s_EventMessage = p_Message["Event Message"];
        var outMessage = '\nEvent Source : ' + s_EventSource
                       + '\nEvent Time : ' + s_EventTime
                       + '\nEvent Message : ' + s_EventMessage
                       + '\nEvent ID : ' + s_EventId    
                       + '\nEvent Identifier Link : ' + s_IdentifierLink; }
//
//  check if CloudWatch Metric Alarm
    var num11 = alertData.search('ALARM');
    var num12 = alertData.search('AlarmName');
    if ((num11 >= 0) && (num12 >= 0)) {
        var m_Msg = JSON.parse(e_SnsMessage);
//        console.log(m_Msg);
        console.log('Processing a CloudWatcj Metric Alarm');
        var metricAlertFlag = 1;
        var mAlarmName = m_Msg["AlarmName"];
        var mAlarmDescription = m_Msg["AlarmDescription"];
        var mAWSAccountId = m_Msg["AWSAccountId"];
        var mNewStateValue = m_Msg["NewStateValue"];
        var mNewStateReason = m_Msg["NewStateReason"];
        var mRegion = m_Msg["Region"];
        var mStateChangeTime = m_Msg["StateChangeTime"];
        var mOldStateValue = m_Msg["OldStateValue"];
        var mTrigger = m_Msg["Trigger"];
        var mMetricName = m_Msg["Trigger"]["MetricName"];
        var mNamespace = m_Msg["Trigger"]["Namespace"];
        var mStatisticalType = m_Msg["Trigger"]["StatisticType"];
        var mStatistic = m_Msg["Trigger"]["Statistic"];
        var mUnit = m_Msg["Trigger"]["Unit"];
        var mDimensions = m_Msg["Trigger"]["Dimensions"];
        var pDimensions = JSON.stringify(mDimensions);
        var mPeriod = m_Msg["Trigger"]["Period"];
        var mEvaluationPeriods = m_Msg["Trigger"]["EvaluationPeriods"];
        var mComparisonOperator = m_Msg["Trigger"]["ComparisonOperator"];
        var mThreshold = m_Msg["Trigger"]["Threshold"];
        var mTreatMissingData = m_Msg["Trigger"]["TreatMissingData"];
        var mEvaluateLowSampleCountPercentile = m_Msg["Trigger"]["EvaluateLowSampleCountPercentile"];
        var outMetrics = '\nAlarm Name : ' + mAlarmName
                        +'\nAlarm Description : ' + mAlarmDescription
                        +'\nAWS Account Id : ' + mAWSAccountId
                        +'\nNew State Value : ' + mNewStateValue
                        +'\nNew State Reason : ' +mNewStateReason
                        +'\nState Change Time : ' + mStateChangeTime
                        +'\nRegion : ' + mRegion    
                        +'\nOld State Value : ' + mOldStateValue;
        var actMetrics = '\nMetric Name : ' + mMetricName
                       + '\nName Space : ' + mNamespace
                       + '\nStatistic : ' + mStatistic
                       + '\nPeriod : ' + mPeriod   
                       + '\nEvaluation Periods : ' + mEvaluationPeriods
                       + '\nComparison Operator : ' + mComparisonOperator
                       + '\nDimensions : ' + pDimensions
                       + '\nThreshold : ' + mThreshold;
        var outMessage =  outMetrics + '\n' + actMetrics;
    };
//
//
//
        console.log('Setting Severity to 1');
        var alert_severity = 1;
        var sl1_ID = "";
  
        //
           if (alert_severity > 1) {
               console.log('Alert Severity is '+ alert_severity);
               var alert_disp = 'NOTICKET';
               return(alert_disp);
           }
//
//         var outMessage = e_SnsMessage;
        // use sl1_ID as an identifier qualifier in the SL Event Policy if needed
         var sl1_ID = "";
   //      var sl1_ID = '[SNS Message Id] ' + e_SnsMessageId;
          var sl1_ID = '[' + e_SnsMessageId + ']';
  //       var f_msg = '  Event Source : ' + e_SnsSubject 
 //        var f_msg = '  SNS Event : ' + e_SnsSubject
         var f_msg = e_SnsSubject
//           var f_msg = '  Event : ' + e_SnsSubject
           + ' SL1_ID : ' + sl1_ID
           + '\nTime : ' + e_SnsTimestamp
           + '\nType : ' + e_SnsType
           + '\nTopicArn : ' +  e_SnsTopicArn 
           + '\nMessage : ' + outMessage;
           if (metricAlertFlag == 1) {
     //         var f_msg = e_SnsSubject; 
              return(f_msg);
           } else {
// comment f_msg = 'NOTICKET'; if you want to forward SNS events    
             var num31 = e_SnsSubject.search('AWS Config');
             if (num31 >= 0) {
                 f_msg = 'NOTICKET';
             }

  //              f_msg = 'NOTICKET';
               return(f_msg);
           }
};
// Function to process CloudWatch Events
//
// Function to post Alert to Sciencelogic
var sendAZalert = function(AZalert) {
    console.log("sendAZalert function entered");
    console.log("Event processed for posting is \n" +AZalert);
    var startPos = AZalert.indexOf('Alarm Name : ');
    var endPos = AZalert.indexOf('Alarm Description :');
    var mylenght = endPos - (startPos + 13);
    var startPos = startPos + 13;
    var alertRule = AZalert.substr([startPos], [mylenght]);
        alertRule = alertRule.trim();
console.log(alertRule);

//    var alertRule = AZalert.substr([startPos], 35);
//    
    console.log('Alert Rule is ' + alertRule);
    // Pull the SL device id to post to from slDidLookup in Application Settings
    var did = supportGroup_did(alertRule);
    console.log('The DID returned is :' + did);
    if (did == null) {
        var did = process.env.slDid;
    }
    var username = process.env.slUser;
    var password = process.env.slPwd;
    var slServerApp = process.env.slServer;
    console.log('HttP Post destination is ' +slServerApp);
    var msgHeader = process.env.slMsgPrefix;
//    var msgHeader = 'AWS:DOITT Alarm:';
// End of environmental variable pulls
    var slAuth = username+':'+password;
    var aligned_resource='/device/'+did;
//    var message = msgHeader + ':' + AZalert;
    var message = msgHeader + AZalert;
    console.log('Event being posted is ' + message);
    var force_ytype='1';
    var force_yid='';
    var force_yname='';
    var threshold='';
    var value='';
    var message_time='';
// Data to post
    var inputData = {'force_ytype':force_ytype,
           'force_yid':force_yid,
           'force_yname':force_yname,
           'message':message,
           'value':value,
           'threshold':threshold,
           'message_time':message_time,
           'aligned_resource':aligned_resource};
   var postData = JSON.stringify(inputData);
// HTTP Post Options
const options = {
  hostname: slServerApp,
  port: 80,
  method: 'POST',
  auth: slAuth,
  path: '/api/alert',
  headers: {
    'Content-Type': 'application/json'
  }
};
//
const reqPost = http.request(options, (resPost) => {
  console.log(`STATUS: ${resPost.statusCode}`);
  console.log(`HEADERS: ${JSON.stringify(resPost.headers)}`);
  resPost.setEncoding('utf8');
  resPost.on('data', (chunk) => {
    console.log(`BODY: ${chunk}`);
  });
  resPost.on('end', () => {
    console.log('No more data in response.');
  });
});
//
reqPost.on('error', (e) => {
  console.error(`problem with request: ${e.message}`);
});
// console.log('postData' + postData);
reqPost.write(postData);
reqPost.end();
// 
};
// This function pulls environmental variables from APP Settings
//
function GetEnvironmentVariable(name)
{  
      return process.env[name];
}

//
// input.body
   var alertData = JSON.stringify(event);   
 // var alertData = {"Records":[{"EventSource":"aws:sns","EventVersion":"1.0","EventSubscriptionArn":"arn:aws:sns:us-east-1:<AWS-Account#>:DMS-task-anastg-311-confirming-tables:e6b7327e-90d1-4238-af2d-6067188d1984","Sns":{"Type":"Notification","MessageId":"b454ec66-5e98-53f0-9069-b9f11296d1a9","TopicArn":"arn:aws:sns:us-east-1:<AWS-Account#>:DMS-task-anastg-311-confirming-tables","Subject":"DMS Notification Message","Message":"{\"Event Source\":\"replication-task\",\"Event Time\":\"2019-07-04 00:35:11.131\",\"Identifier Link\":\"https://console.aws.amazon.com/dms/home?region=us-east-1#tasks:ids=anastg-311-confirming-tables\\nSourceId: anastg-311-confirming-tables \",\"Event ID\":\"http://docs.aws.amazon.com/dms/latest/userguide/CHAP_Events.html#DMS-EVENT-0078 \",\"Event Message\":\"Replication task has failed.\\nReason: Last Error  Oracle CDC maximum retry counter exceeded. Stop Reason FATAL_ERROR Error Level FATAL.\"}","Timestamp":"2019-07-04T00:35:26.293Z","SignatureVersion":"1","Signature":"jmumX1l8R2iBNNMUaeinte4jfs9uScyr8dfuEXDjtBQ8JGtRrjSt1PtpjO4/Kr3oukVE24VZOgZ3Bu0nx6i4Vw7fQEHJYejWiWNAjKTdE6jNGcCd08xL8oz0iPB5vQfpB9/WrW96wSbmN8GC8KkwVh3VXp79c426yySgfDK3Gg7x2tjLdRcBEwDcNzRiEwkNQS0UuVBqU1FUqVqLUfOzIjY/ARz9N4O5bYZygj0InFofk6X5BkGSf2b3PKhIme2C+QGM1I5g2eGAojHiDqgOEoItyk8qu0Lr9+xt77X5bYOufsQdXdy4VyrgIAbPBuHpdk9DJNV9bMF0YuXG10p8eg==","SigningCertUrl":"https://sns.us-east-1.amazonaws.com/SimpleNotificationService-6aad65c2f9911b05cd53efda11f913f9.pem","UnsubscribeUrl":"https://sns.us-east-1.amazonaws.com/?Action=Unsubscribe&SubscriptionArn=arn:aws:sns:us-east-1:<AWS-Account#>:DMS-task-anastg-311-confirming-tables:e6b7327e-90d1-4238-af2d-6067188d1984","MessageAttributes":{}}}]};
// Metric Alarm
//   var alertData = {"Records":[{"EventSource":"aws:sns","EventVersion":"1.13","EventSubscriptionArn":"arn:aws:sns:us-east-1:83907984961736:AWStoSciencelogic:74819ea3-f8d9-44d4-814b-9eb817a48ba8","Sns":{"Type":"Notification","MessageId":"e89047a2-6536-5cc1-9ad2-12fa8d7b39e5","TopicArn":"arn:aws:sns:us-east-1:907984961736:AWStoSciencelogic","Subject":"ALARM: \"aws-redshift-analytics311-stg-Compute-0_PercentageDiskSpaceUsed\" in US East (N. Virginia)-","Message":"{\"AlarmName\":\"aws-redshift-analytics311-stg-Compute-0_PercentageDiskSpaceUsed\",\"AlarmDescription\":\"aws redshift analytics311-stg Compute-0 PercentageDiskSpaceUsed=>20\",\"AWSAccountId\":\"<AWS-Account#>\",\"NewStateValue\":\"ALARM\",\"NewStateReason\":\"Threshold Crossed: 1 datapoint [13.663940429687496 (17/05/19 16:44:00)] was greater than or equal to the threshold (10.0).\",\"StateChangeTime\":\"2019-05-17T16:49:17.105+0000\",\"Region\":\"US East (N. Virginia)\",\"OldStateValue\":\"OK\",\"Trigger\":{\"MetricName\":\"PercentageDiskSpaceUsed\",\"Namespace\":\"AWS/Redshift\",\"StatisticType\":\"Statistic\",\"Statistic\":\"AVERAGE\",\"Unit\":null,\"Dimensions\":[{\"value\":\"Compute-0\",\"name\":\"NodeID\"},{\"value\":\"analytics311-stg\",\"name\":\"ClusterIdentifier\"}],\"Period\":300,\"EvaluationPeriods\":1,\"ComparisonOperator\":\"GreaterThanOrEqualToThreshold\",\"Threshold\":10.0,\"TreatMissingData\":\"- TreatMissingData:                    breaching\",\"EvaluateLowSampleCountPercentile\":\"\"}}","Timestamp":"2019-05-17T16:49:17.174Z","SignatureVersion":"1","Signature":"ClYzGIPMk+8dGKMlyanP2c7Jpuu4l82I7AHLWenEmRpIcPq5YtlSkGtZgF+QTCX5zEsh+90VZr097LgULTLjIvaCFPuARoGBzQqXVBn0ePOHOwQlEewO2QB6xDAG6H2MwrGdLosRZ0FkWn4/wZyAWR4RQzqpRlwvOhrOResNejWjH7lg5a/SUZT0zWQPJTuy/vjzmSiHvGWTMlbH6MmEnx1AlLIP4YDIkR8pNySaAfyfm8YJfO8Q5AUvJTFZdWGGNejSAKZrM/sC94zuwhZ5xWV9adCa7aoMWEaRIGw0sdNpGuAvi6jvFw4Xe99jKAtbsVBlGw3RVS6D9yJq1VYQUQ==","SigningCertUrl":"https://sns.us-east-1.amazonaws.com/SimpleNotificationService-6aad65c2f9911b05cd53efda11f913f9.pem","UnsubscribeUrl":"https://sns.us-east-1.amazonaws.com/?Action=Unsubscribe&SubscriptionArn=arn:aws:sns:us-east-1:907984961736:AWStoSciencelogic:74819ea3-f8d9-44d4-814b-9eb817a48ba8","MessageAttributes":{}}}]};
// var alertData = {"actionState":"Succeeded","stateUpdateTimestamp":1558099819692,"notificationResource":"arn:aws:sns:us-east-1:907984961736:AWStoSciencelogic","publishedMessage":"{\"default\":\"{\\\"AlarmName\\\":\\\"aws-redshift-analytics311-stg-Compute-0_PercentageDiskSpaceUsed\\\",\\\"AlarmDescription\\\":\\\"aws redshift analytics311-stg Compute-0 PercentageDiskSpaceUsed=>20\\\",\\\"AWSAccountId\\\":\\\"<AWS-Account#>\\\",\\\"NewStateValue\\\":\\\"ALARM\\\",\\\"NewStateReason\\\":\\\"Threshold Crossed: 1 datapoint [13.663940429687496 (17/05/19 13:25:00)] was greater than or equal to the threshold (10.0).\\\",\\\"StateChangeTime\\\":\\\"2019-05-17T13:30:19.692+0000\\\",\\\"Region\\\":\\\"US East (N. Virginia)\\\",\\\"OldStateValue\\\":\\\"OK\\\",\\\"Trigger\\\":{\\\"MetricName\\\":\\\"PercentageDiskSpaceUsed\\\",\\\"Namespace\\\":\\\"AWS/Redshift\\\",\\\"StatisticType\\\":\\\"Statistic\\\",\\\"Statistic\\\":\\\"AVERAGE\\\",\\\"Unit\\\":null,\\\"Dimensions\\\":[{\\\"value\\\":\\\"Compute-0\\\",\\\"name\\\":\\\"NodeID\\\"},{\\\"value\\\":\\\"analytics311-stg\\\",\\\"name\\\":\\\"ClusterIdentifier\\\"}],\\\"Period\\\":300,\\\"EvaluationPeriods\\\":1,\\\"ComparisonOperator\\\":\\\"GreaterThanOrEqualToThreshold\\\",\\\"Threshold\\\":10.0,\\\"TreatMissingData\\\":\\\"- TreatMissingData:                    breaching\\\",\\\"EvaluateLowSampleCountPercentile\\\":\\\"\\\"}}\",\"sms\":\"ALARM: \\\"aws-redshift-analytics311-stg-Compute-0_PercentageDiskSpaceUsed\\\" in US East (N. Virginia)\",\"email\":\"You are receiving this email because your Amazon CloudWatch Alarm \\\"aws-redshift-analytics311-stg-Compute-0_PercentageDiskSpaceUsed\\\" in the US East (N. Virginia) region has entered the ALARM state, because \\\"Threshold Crossed: 1 datapoint [13.663940429687496 (17/05/19 13:25:00)] was greater than or equal to the threshold (10.0).\\\" at \\\"Friday 17 May, 2019 13:30:19 UTC\\\".\\n\\nView this alarm in the AWS Management Console:\\nhttps://console.aws.amazon.com/cloudwatch/home?region=us-east-1#s=Alarms&alarm=aws-redshift-analytics311-stg-Compute-0_PercentageDiskSpaceUsed\\n\\nAlarm Details:\\n- Name:                       aws-redshift-analytics311-stg-Compute-0_PercentageDiskSpaceUsed\\n- Description:                aws redshift analytics311-stg Compute-0 PercentageDiskSpaceUsed=>20\\n- State Change:               OK -> ALARM\\n- Reason for State Change:    Threshold Crossed: 1 datapoint [13.663940429687496 (17/05/19 13:25:00)] was greater than or equal to the threshold (10.0).\\n- Timestamp:                  Friday 17 May, 2019 13:30:19 UTC\\n- AWS Account:                <AWS-Account#>\\n\\nThreshold:\\n- The alarm is in the ALARM state when the metric is GreaterThanOrEqualToThreshold 10.0 for 300 seconds. \\n\\nMonitored Metric:\\n- MetricNamespace:                     AWS/Redshift\\n- MetricName:                          PercentageDiskSpaceUsed\\n- Dimensions:                          [NodeID = Compute-0] [ClusterIdentifier = analytics311-stg]\\n- Period:                              300 seconds\\n- Statistic:                           Average\\n- Unit:                                not specified\\n- TreatMissingData:                    breaching\\n\\n\\nState Change Actions:\\n- OK: \\n- ALARM: [arn:aws:sns:us-east-1:907984961736:AWStoSciencelogic]\\n- INSUFFICIENT_DATA: \\n\"}","error":null};
// Metric Clear
// var alertData = {"Records":[{"EventSource":"aws:sns","EventVersion":"1.8","EventSubscriptionArn":"arn:aws:sns:us-east-1:83907984961736:AWStoSciencelogic:74819ea3-f8d9-44d4-814b-9eb817a48ba8","Sns":{"Type":"Notification","MessageId":"e89047a2-6536-5cc1-9ad2-12fa8d7b39e5","TopicArn":"arn:aws:sns:us-east-1:907984961736:AWStoSciencelogic","Subject":"ALARM: \"aws-redshift-analytics311-stg-Compute-0_PercentageDiskSpaceUsed\" in US East (N. Virginia)-","Message":"{\"AlarmName\":\"aws-redshift-analytics311-stg-Compute-0_PercentageDiskSpaceUsed\",\"AlarmDescription\":\"aws redshift analytics311-stg Compute-0 PercentageDiskSpaceUsed=>20\",\"AWSAccountId\":\"<AWS-Account#>\",\"NewStateValue\":\"OK\",\"NewStateReason\":\"Threshold Crossed: 1 datapoint [13.663940429687496 (17/05/19 16:44:00)] was greater than or equal to the threshold (10.0).\",\"StateChangeTime\":\"2019-05-17T16:49:17.105+0000\",\"Region\":\"US East (N. Virginia)\",\"OldStateValue\":\"OK\",\"Trigger\":{\"MetricName\":\"PercentageDiskSpaceUsed\",\"Namespace\":\"AWS/Redshift\",\"StatisticType\":\"Statistic\",\"Statistic\":\"AVERAGE\",\"Unit\":null,\"Dimensions\":[{\"value\":\"Compute-0\",\"name\":\"NodeID\"},{\"value\":\"analytics311-stg\",\"name\":\"ClusterIdentifier\"}],\"Period\":300,\"EvaluationPeriods\":1,\"ComparisonOperator\":\"GreaterThanOrEqualToThreshold\",\"Threshold\":10.0,\"TreatMissingData\":\"- TreatMissingData:                    breaching\",\"EvaluateLowSampleCountPercentile\":\"\"}}","Timestamp":"2019-05-17T16:49:17.174Z","SignatureVersion":"1","Signature":"ClYzGIPMk+8dGKMlyanP2c7Jpuu4l82I7AHLWenEmRpIcPq5YtlSkGtZgF+QTCX5zEsh+90VZr097LgULTLjIvaCFPuARoGBzQqXVBn0ePOHOwQlEewO2QB6xDAG6H2MwrGdLosRZ0FkWn4/wZyAWR4RQzqpRlwvOhrOResNejWjH7lg5a/SUZT0zWQPJTuy/vjzmSiHvGWTMlbH6MmEnx1AlLIP4YDIkR8pNySaAfyfm8YJfO8Q5AUvJTFZdWGGNejSAKZrM/sC94zuwhZ5xWV9adCa7aoMWEaRIGw0sdNpGuAvi6jvFw4Xe99jKAtbsVBlGw3RVS6D9yJq1VYQUQ==","SigningCertUrl":"https://sns.us-east-1.amazonaws.com/SimpleNotificationService-6aad65c2f9911b05cd53efda11f913f9.pem","UnsubscribeUrl":"https://sns.us-east-1.amazonaws.com/?Action=Unsubscribe&SubscriptionArn=arn:aws:sns:us-east-1:<AWSAccount#>:AWStoSciencelogic:74819ea3-f8d9-44d4-814b-9eb817a48ba8","MessageAttributes":{}}}]};
// 
//
// Metric Alert
 //  Uncomment line below if testing with test data above
//   var alertData = JSON.stringify(alertData);
  console.log('Input Received, Running... ' + alertData);
 var num = 0;
// console.log('event is ' + event);
 console.log('alertData is ' + alertData);
  //
// Process CloudWatch Events
    var num = alertData.search('EventSource');
    var num1 = alertData.search('EventVersion');
    if ((num >= 0) && (num1 >= 0)) {
         console.log('AWS Event with EventSource being processed');
         var f_msg = prcAWSevent(alertData);
         if (f_msg == 'NOTICKET') {
             console.log('<<< Event not forwarded to Sciencelogic >>>');
         } else {
           console.log('fmsg is ' + f_msg);
           sendAZalert(f_msg);
        }
//      return('Good Run');
      context.done;
   }
//   
//
};
//