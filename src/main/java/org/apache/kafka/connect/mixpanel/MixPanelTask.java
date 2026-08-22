package org.apache.kafka.connect.mixpanel;

import org.apache.commons.codec.digest.DigestUtils;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.lang.Math.toIntExact;

/**
 * Implementation of the task interface for pulling event data from the Mixpanel API.
 * Created by Kostas.
 */
public class MixPanelTask extends SourceTask {

    private static final String TOPIC_NAME = "topic";
    private static final String BASIC_AUTH_USERNAME = "basic_auth_username";
    private static final String BASIC_AUTH_PASSWORD = "basic_auth_password";
    private static final String FROM_DATE = "from_date";
    private static final String ENDPOINT = "https://data.mixpanel.com/api/2.0/export/";
    private static final String SERVICE_FIELD = "service";
    private static final String POSITION_FIELD = "position";

    private String topic;
    private String basic_auth_username;
    private String basic_auth_password;
    private String from_date;
    private String to_date;
    private String latestDate;
    final AtomicBoolean done = new AtomicBoolean(false);

    private static final Schema VALUE_SCHEMA = Schema.STRING_SCHEMA;

    private BlockingQueue<String> msgs;
    private ExecutorService executor;

    public String version() {
        return new MixPanelConnector().version();
    }

    /**
     * Initialization of the task, takes care of the configuration plus creates the structured needed for communicating
     * with the client thread.
     */
    @Override
    public void start(Map<String, String> map) {
        topic = map.get(TOPIC_NAME);
        basic_auth_username = map.get(BASIC_AUTH_USERNAME);
        basic_auth_password = map.get(BASIC_AUTH_PASSWORD);
        from_date = map.get(FROM_DATE);
        to_date = DateUtils.getCurrentDate();
        latestDate = getStoredDate();
        msgs = new LinkedBlockingQueue<>(1000);
        executor = Executors.newSingleThreadExecutor();
    }

    /**
     * Polls the task for new data.
     */
    @Override
    public List<SourceRecord> poll() throws InterruptedException {

       while(true){
           if(latestDate == null){
               this.to_date = DateUtils.getCurrentDate();
               break;
           }else if(DateUtils.compare(latestDate, DateUtils.getCurrentDate()) >= 0){
               TimeUnit.HOURS.sleep(1);
           }else if(DateUtils.compare(latestDate, DateUtils.getCurrentDate()) < 0){
               from_date = latestDate;
               to_date = DateUtils.addOneDay(from_date);
               break;
           }
       }
        try {

            final ArrayList<SourceRecord> records = new ArrayList<>();
            MixPanelClient client = new MixPanelClient(msgs, done,ENDPOINT, basic_auth_username, basic_auth_password, from_date, to_date);
            executor.submit(client);

            while(msgs.isEmpty()){
                TimeUnit.SECONDS.sleep(1);
            }
            while(!done.get() || !msgs.isEmpty()){
                String v = msgs.poll();
                if(v != null ){
                   records.add(new SourceRecord(offsetKey("mixpanel"), offsetValue(to_date), topic, VALUE_SCHEMA, v));
                }
            }
            latestDate = to_date;
            return records;
        }catch(Exception e){
            e.printStackTrace();
        }
        return null;
    }

    @Override
    public void stop() {
        executor.shutdown();

    }

    private String getStoredDate(){
        Map<String, Object> offset = context.offsetStorageReader().offset(Collections.singletonMap(SERVICE_FIELD, "mixpanel"));
        if( offset == null){
            return null;
        }else{
            Object off = offset.get(POSITION_FIELD);
            if(off == null || !(off instanceof String)){
                return null;
            }else{
               return (String) off;
            }
        }
    }

    private Map<String, String> offsetKey(String service) {
        return Collections.singletonMap(SERVICE_FIELD, service);
    }

    private Map<String, String> offsetValue(String pos) {return Collections.singletonMap(POSITION_FIELD, pos);}
}
