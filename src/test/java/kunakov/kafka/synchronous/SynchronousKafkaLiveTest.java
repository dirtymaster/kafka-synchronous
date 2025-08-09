package kunakov.kafka.synchronous;

import kunakov.kafka.synchronous.dto.NotificationDispatchRequest;
import kunakov.kafka.synchronous.dto.NotificationDispatchResponse;
import kunakov.kafka.synchronous.service.NotificationDispatchService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.util.concurrent.ExecutionException;

import static org.assertj.core.api.AssertionsForClassTypes.assertThat;

@SpringBootTest
public class SynchronousKafkaLiveTest {
    @Autowired
    private NotificationDispatchService notificationDispatchService;

    @Test
    void whenNotificationRequestSent_thenReplyReceived()
            throws ExecutionException, InterruptedException {
        NotificationDispatchRequest request
                = new NotificationDispatchRequest("test@it.com", "test-content");

        NotificationDispatchResponse response = notificationDispatchService.dispatch(request);

        assertThat(response.notificationId())
            .isNotNull();
    }
}