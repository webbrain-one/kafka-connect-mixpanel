# kafka-connect-mixpanel
The connector loads your events data from Mixpanel to Kafka. 
Currently the SourceRecords created have a simple **STRING_SCHEMA**.

# Building
You can build the connector with Maven:
```
mvn clean
mvn package
```

## Sample Configuration
```ini
name=mixpanel-connector
connector.class=org.apache.kafka.connect.mixpanel.MixPanelConnector
tasks.max=1
basic_auth_username = YOUR_MIXPANEL_PROJECT_API_SECRET
basic_auth_password = YOUR_MIXPANEL_SERVICE_ACCOUNT_SECRET
from_date = 2016-02-01
topic=mixp
```
* **name**: name of the connector.
* **connector.class**: class of the implementation of the connector.
* **tasks.max**: maximum number of tasks to create. Even if you put a number greater than one here it will be ignored by the implementation.
* **basic_auth_username**: the username for HTTP Basic Auth. For Mixpanel service accounts this is the project API secret.
* **basic_auth_password**: the password for HTTP Basic Auth. For Mixpanel service accounts this is the service account secret.
* **from_date**: Some date in the past from when you would like to start pulling data.
* **topic**: the name of the Kafka topic where the data will be pushed.


Made with &#9829; from the [Blendo](https://www.blendo.co/) team