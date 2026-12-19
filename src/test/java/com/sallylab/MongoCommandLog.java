package com.sallylab;

import com.mongodb.event.CommandListener;
import com.mongodb.event.CommandStartedEvent;
import org.springframework.boot.autoconfigure.mongo.MongoClientSettingsBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * Chỉ có trong test: ghi lại mọi lệnh GHI gửi tới MongoDB, để test đếm được một thao tác tốn bao nhiêu lệnh ghi (ví dụ
 * nộp bài phải chỉ tốn một). Nằm trong package {@code com.sallylab} nên ứng dụng tự quét thấy khi chạy test.
 */
@Component
public class MongoCommandLog implements CommandListener {

    private static final Set<String> WRITES = Set.of("insert", "update", "delete", "findAndModify");

    private final Queue<String> writes = new ConcurrentLinkedQueue<>();

    @Bean
    MongoClientSettingsBuilderCustomizer mongoCommandLogCustomizer() {
        return settings -> settings.addCommandListener(this);
    }

    @Override
    public void commandStarted(CommandStartedEvent event) {
        if (WRITES.contains(event.getCommandName())) {
            writes.add(event.getCommand().toJson());
        }
    }

    /** Số lệnh ghi có nhắc tới giá trị này (ví dụ {@code _id} của một bài làm) trong nội dung lệnh. */
    public long writesMentioning(String value) {
        String quoted = "\"" + value + "\"";
        return writes.stream().filter(command -> command.contains(quoted)).count();
    }
}
