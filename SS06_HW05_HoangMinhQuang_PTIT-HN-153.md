1. Mô tả ngắn gọn ý đồ thiết kế quy trình 3 bước
Quy trình 3 bước được thiết kế theo tư duy tịnh tiến từ Chiến lược -> Kiến trúc -> Thực thi:
Bước 1 (Chiến lược): Định hình hạ tầng (Message Broker). Việc cân nhắc giữa Kafka và RabbitMQ giúp hệ thống chọn đúng công cụ dựa trên tính chất dữ liệu (Stream log vs. Giao dịch định tuyến cụ thể).

Bước 2 (Kiến trúc): Đảm bảo tính bền vững (Resilience) và độ chính xác của dữ liệu. Thiết kế cơ chế chống lặp (Idempotency) là bắt buộc trong hệ thống phân tán để tránh lỗi nghiệp vụ (như gửi trùng email hoặc cộng điểm 2 lần).

Bước 3 (Thực thi): Hiện thực hóa giải pháp bằng mã nguồn chuẩn doanh nghiệp, bao gồm cơ chế chịu lỗi (Retry) và cô lập thông tin lỗi (DLQ).

2. Nội dung của 3 Lượt Prompt tương ứng
Prompt 1: Tư vấn và lựa chọn Broker
Prompt: "Tôi là System Designer của dự án SpeedyCart. Hãy so sánh hai Message Broker là Apache Kafka và RabbitMQ để điều phối sự kiện OrderCompletedEvent. Hãy lập bảng so sánh thuần văn bản (không dùng ký tự toán học phức tạp) về: Hiệu năng (Throughput), Khả năng mở rộng (Scalability), và Độ tin cậy (Reliability). Đưa ra khuyến nghị nên chọn cái nào."

Prompt 2: Phân tích kịch bản sập hệ thống (What-if & Idempotency)
Prompt: "Giả định kịch bản: Dịch vụ Email Service bị sập trong 3 tiếng. Tin nhắn trên Broker có bị mất không? Khi dịch vụ này hoạt động trở lại, làm thế nào để đảm bảo không gửi trùng email cho khách hàng (Idempotency)? Hãy đề xuất giải pháp chi tiết sử dụng Redis làm Idempotency Key Store."

Prompt 3: Thiết kế Prompt sinh mã nguồn CoT (Code Generation)
Prompt: "Hãy đóng vai Senior Developer, viết mã nguồn Java Spring Boot cho một Kafka Consumer xử lý OrderCompletedEvent. Sử dụng cấu trúc CoT suy luận từng bước. Yêu cầu: Dùng @KafkaListener, tích hợp với RedisTemplate để check-and-set Event ID chống trùng. Nếu gọi Mail Server lỗi, thực hiện tự động Retry 3 lần, nếu vẫn lỗi thì đẩy sang Dead Letter Queue (DLQ). Log đầy đủ bằng @Slf4j."

3. Minh chứng thực tế (Text Log phản hồi từ AI)
[AI Response Log - Lượt 1: So sánh Broker]
1. Đánh giá tính chất lưu trữ của Broker khi Consumer sập
RabbitMQ: Tin nhắn được lưu trên hàng đợi (Queue). Nếu cấu hình queue dạng durable và tin nhắn dạng persistent, tin nhắn sẽ nằm an toàn trên đĩa cứng của Broker cho đến khi Email Service sống lại và xác nhận (ACK) đã xử lý.

Apache Kafka: Tin nhắn được ghi vào các phân vùng (Partition) dưới dạng log phân tán và lưu trên đĩa cứng theo thời gian (mặc định 7 ngày). Do đó, Email Service sập 3 tiếng không làm mất dữ liệu; khi hoạt động lại, nó chỉ cần đọc tiếp từ vị trí chỉ mục (Offset) cũ.

2. Bảng so sánh giữa Apache Kafka và RabbitMQ

| Tiêu chí | Apache Kafka | RabbitMQ |
| :--- | :--- | :--- |
| **Hiệu năng (Throughput)** | Cự kỳ cao (Hàng triệu tin nhắn/giây nhờ cơ chế ghi log tuần tự). | Cao (Hàng chục ngàn tin nhắn/giây, chậm hơn do phải quản lý trạng thái ACK phức tạp). |
| **Khản năng mở rộng** | Rất dễ dàng thông qua việc phân mảnh dữ liệu (Partitioning). | Khó khăn hơn khi scale-up, phụ thuộc vào cấu trúc Cluster và Replication. |
| **Độ tin cậy (Reliability)** | Rất cao, dữ liệu được nhân bản tự động sang nhiều node khác nhau. | Rất cao nếu bật cấu hình Mirror Queue hoặc Quorum Queue. |

Khuyến nghị: Chọn Apache Kafka nếu hệ thống cần lưu vết log sự kiện lâu dài và có nhiều dịch vụ khác cùng nghe. Chọn RabbitMQ nếu cần các tính năng định tuyến tin nhắn (Routing) phức tạp, linh hoạt. Trong bài toán này, cả hai đều đáp ứng tốt nếu cấu hình lưu đĩa cứng.

[AI Response Log - Lượt 2: Giải pháp Idempotency với Redis]

Để ngăn chặn việc Email Service gửi 2 lần một email cho cùng một đơn hàng khi tiêu thụ lại tin nhắn, ta áp dụng cơ chế Idempotency Consumer Pattern sử dụng Redis:

1. Sinh mã định danh duy nhất (Event ID): Mỗi sự kiện đơn hàng phát ra phải gắn liền với một ID duy nhất (ví dụ: event_id: "EVT_ORD_100234").

2. Cơ chế Check-and-Set toán tử đơn tử (Atomic): Khi Consumer nhận được tin nhắn:

Consumer gọi lệnh SETNX (Set if Not Exists) lên Redis với key là idempotency:order:EVT_ORD_100234 kèm thời gian hết hạn (TTL) là 24 giờ.

Trường hợp 1 (Thành công - Trả về 1): Key chưa từng tồn tại -> Đây là tin nhắn mới -> Tiến hành gửi email và xác nhận hoàn tất.

Trường hợp 2 (Thất bại - Trả về 0): Key đã tồn tại -> Tin nhắn này đã hoặc đang được xử lý bởi luồng khác -> Bỏ qua tin nhắn (Skip/Drop), không gửi lại email.

[AI Response Log - Lượt 3: Mã nguồn Kafka Consumer hoàn chỉnh]

package com.speedycart.event;

import lombok.Data;

@Data
public class OrderCompletedEvent {
    private String eventId;
    private String orderId;
    private String customerEmail;
    private String customerName;
}

Class Kafka Consumer: OrderEventListener.java
package com.speedycart.listener;

import com.speedycart.event.OrderCompletedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

import java.time.Duration;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderEventListener {

    private final StringRedisTemplate redisTemplate;
    // Giả lập một dịch vụ gửi Mail bên thứ ba
    private final EmailService emailService; 

    /**
     * @RetryableTopic: Tự động tạo Topic Retry và DLQ.
     * Thử lại tối đa 3 lần (attempts = 3), mỗi lần cách nhau 2 giây.
     */
    @RetryableTopic(
            attempts = "3",
            backoff = @Backoff(delay = 2000),
            dltTopicSuffix = "-dlq"
    )
    @KafkaListener(topics = "order-completed-events", groupId = "email-service-group")
    public void handleOrderCompletedEvent(OrderCompletedEvent event) {
        log.info("Nhận được sự kiện hoàn tất đơn hàng. Event ID: {}, Order ID: {}", event.getEventId(), event.getOrderId());

        // Bước 1: Kiểm tra tính trùng lặp (Idempotency Check) bằng Redis
        String redisKey = "idempotency:order:" + event.getEventId();
        // Set key với thời gian sống (TTL) là 24 giờ nếu chưa tồn tại
        Boolean isFirstTime = redisTemplate.opsForValue().setIfAbsent(redisKey, "PROCESSING", Duration.ofHours(24));

        if (Boolean.FALSE.equals(isFirstTime)) {
            log.warn("Sự kiện trùng lặp bị phát hiện! Bỏ qua xử lý cho Event ID: {}", event.getEventId());
            return; // Thoát luồng, không xử lý lại
        }

        try {
            // Bước 2: Gọi dịch vụ gửi Email
            log.info("Tiến hành gửi email xác nhận đơn hàng cho khách hàng: {}", event.getCustomerEmail());
            emailService.sendHtmlEmail(event.getCustomerEmail(), "Xác nhận đơn hàng " + event.getOrderId());
            
            // Cập nhật trạng thái thành công trên Redis
            redisTemplate.opsForValue().set(redisKey, "SUCCESS", Duration.ofHours(24));
            log.info("Xử lý sự kiện và gửi email thành công cho Event ID: {}", event.getEventId());
            
        } catch (Exception e) {
            log.error("Lỗi khi gửi email cho Event ID: {}. Lý do: {}", event.getEventId(), e.getMessage());
            // Xóa key trên Redis để luồng Retry tiếp theo có cơ hội được thực thi lại
            redisTemplate.delete(redisKey);
            // Ném ngoại lệ để kích hoạt cơ chế Retry của Spring Kafka
            throw e; 
        }
    }

    /**
     * Xử lý khi tin nhắn thất bại vượt quá 3 lần (Dead Letter Queue Handler)
     */
    @DltHandler
    public void handleDeadLetterQueue(OrderCompletedEvent event, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        log.error("SỰ CỐ NGHIÊM TRỌNG: Sự kiện có Event ID: {} đã thất bại vượt quá 3 lần thử lại trên topic {}. Chuyển hướng sang DLQ cứu hộ!", 
                event.getEventId(), topic);
        // Tại đây có thể ghi đè log lỗi vào DB riêng hoặc bắn cảnh báo Slack/Telegram cho đội ngũ kỹ thuật can thiệp thủ công
    }
}

// Interface giả lập bổ trợ cho code chạy
interface EmailService {
    void sendHtmlEmail(String to, String subject);
}