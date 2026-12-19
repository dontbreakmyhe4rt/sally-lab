package com.sallylab.survey;

import com.sallylab.cache.LocalCache;
import com.sallylab.cache.LocalCaches;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

/**
 * Cache định nghĩa khảo sát, MỘT tầng trong JVM: cache {@value #CACHE} lấy từ bean chung {@link LocalCaches}.
 *
 * <pre>
 *  get(id) ─► Caffeine (trong JVM, 5 giây, gộp tải cùng key) ─miss─► MongoDB
 * </pre>
 *
 * <h2>Vì sao chỉ cần một tầng</h2>
 * <ul>
 *   <li><b>Nội dung khảo sát bất biến khi đã mở</b> (tiêu đề, câu hỏi, số suất quà): chỉ sửa được lúc còn DRAFT, xem
 *       {@link SurveyAdminService#update}. Không có dữ liệu cũ để xóa, nên không cần Pub/Sub, không cần xóa hai lần.</li>
 *   <li><b>Dữ liệu nhỏ, đọc cực nhiều, ai đọc cũng như nhau</b>: hợp nhất với cache trong JVM. Đọc mất vài trăm
 *       nanosecond, không qua mạng, không có hot key. Nếu để trên Redis, MỘT key nằm trên MỘT node sẽ gánh mọi lượt mở
 *       form và mọi lần lưu câu (vài chục nghìn lần/giây, hàng trăm MB/s băng thông), tranh tài nguyên với đường ghi.</li>
 *   <li><b>Tải xuống MongoDB không phụ thuộc TPS</b>: mỗi instance đọc DB tối đa một lần mỗi 5 giây cho mỗi khảo sát.
 *       20 instance là 4 lần đọc/giây, dù có bao nhiêu người đang làm khảo sát.</li>
 * </ul>
 *
 * <h2>Thứ duy nhất còn đổi: trạng thái</h2>
 * Mở và đóng khảo sát đổi {@code status}. Instance xử lý request quản trị bỏ bản cache của mình ngay
 * ({@link #evict}); instance khác thấy sau tối đa TTL của cache (5 giây). Vì nội dung không đổi sau khi mở, một bản cache
 * mang trạng thái OPEN luôn có nội dung đúng; chỉ có thể nhận thêm câu trả lời tối đa 5 giây sau khi đóng. Với khảo sát
 * thì chấp nhận được. Cần đóng đúng từng mili giây thì lưu hạn chót {@code closesAt} trong khảo sát (bất biến) để mỗi
 * instance tự so với đồng hồ.
 *
 * <h2>Chống sự cố cache</h2>
 * <ul>
 *   <li><b>Stampede</b> (key hết hạn, hàng nghìn request cùng đọc DB) và <b>penetration</b> (id không tồn tại, lần nào
 *       cũng xuống DB): {@link LocalCache#get} gộp các lần tải cùng key và cache cả kết quả "không có".</li>
 *   <li><b>Nạp sẵn</b> khi mở khảo sát ({@link #warmUp}), để những người vào đầu tiên không phải chờ DB.</li>
 * </ul>
 */
@Component
public class SurveyCache {

    /** Tên cache trong {@code sally.cache.specs}. */
    public static final String CACHE = "surveys";

    private final ReactiveMongoTemplate mongo;
    private final LocalCache<String, Survey> local;

    public SurveyCache(ReactiveMongoTemplate mongo, LocalCaches caches) {
        this.mongo = mongo;
        this.local = caches.get(CACHE);
    }

    /** Rỗng nếu khảo sát không tồn tại. */
    public Mono<Survey> get(String id) {
        return local.get(id, this::loadFromMongo);
    }

    /** Nạp trước vào cache, ví dụ ngay khi mở khảo sát, để những người vào đầu tiên không phải chờ đọc DB. */
    public Mono<Void> warmUp(String id) {
        return get(id).then();
    }

    /**
     * Bỏ bản cache của instance NÀY, gọi sau khi đổi trạng thái trên MongoDB. Instance khác tự làm mới sau tối đa
     * TTL: chấp nhận được vì chỉ trạng thái đổi, nội dung thì không.
     */
    public void evict(String id) {
        local.evict(id);
    }

    private Mono<Survey> loadFromMongo(String id) {
        return mongo.findById(id, Survey.class);
    }
}
