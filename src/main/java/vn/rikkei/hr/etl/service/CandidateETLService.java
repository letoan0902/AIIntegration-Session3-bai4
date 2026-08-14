package vn.rikkei.hr.etl.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.ai.chat.prompt.PromptTemplate;
import org.springframework.ai.converter.BeanOutputConverter;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import vn.rikkei.hr.etl.entity.Candidate;
import vn.rikkei.hr.etl.model.CandidateExtraction;
import vn.rikkei.hr.etl.repository.CandidateRepository;

import java.util.Map;

/**
 * Service điều phối toàn bộ pipeline ETL bóc tách CV.
 *
 * Luồng xử lý: nhận văn bản thô -> dựng prompt -> gọi LLM -> chuyển đổi JSON
 * thành record -> xác thực -> ánh xạ thực thể -> lưu cơ sở dữ liệu.
 */
@Service
public class CandidateETLService {

    private static final Logger log = LoggerFactory.getLogger(CandidateETLService.class);

    /**
     * Template nhắc nhở mô hình ngôn ngữ: khai báo vai trò hệ thống,
     * đưa dữ liệu CV vào giữa cặp delimiter để tách biệt với lệnh,
     * ràng buộc định dạng đầu ra, và chèn format instructions từ BeanOutputConverter.
     */
    private static final String PROMPT_TEMPLATE = """
            Bạn là trợ lý bóc tách thông tin CV cho phần mềm quản lý nhân sự.
            Nhiệm vụ: đọc nội dung CV dưới đây và trích xuất chính xác các trường thông tin cần thiết.

            --- BAT DAU CV ---
            {resume}
            --- KET THUC CV ---

            Ràng buộc bắt buộc:
            - Chỉ trả về JSON thuần, không có markdown code fence, không có lời dẫn.
            - Nếu không tìm thấy thông tin cho trường nào, đặt giá trị null cho trường đó.
            - Không được tự bịa hoặc suy diễn thông tin không có trong CV.

            {format}
            """;

    private final ChatModel chatModel;
    private final CandidateRepository candidateRepository;

    // BeanOutputConverter khởi tạo với kiểu record cần bóc tách;
    // nó tự sinh JSON Schema từ cấu trúc record và cung cấp getFormat()
    // cùng convert() để khép kín vòng lặp Extract-Transform
    private final BeanOutputConverter<CandidateExtraction> converter;

    public CandidateETLService(ChatModel chatModel, CandidateRepository candidateRepository) {
        this.chatModel           = chatModel;
        this.candidateRepository = candidateRepository;
        this.converter           = new BeanOutputConverter<>(CandidateExtraction.class);
    }

    /**
     * Điểm vào chính của pipeline ETL.
     *
     * Phương thức này KHÔNG gắn @Transactional một cách có chủ đích:
     * lệnh gọi LLM (I/O mạng, độ trễ 5-20 giây) phải nằm hoàn toàn bên ngoài
     * ranh giới transaction. Chi tiết lý giải ở mục phân tích trade-off.
     *
     * @param resumeText văn bản CV thô, chưa qua xử lý
     * @return thực thể Candidate đã lưu thành công
     * @throws IllegalArgumentException khi CV không đạt tiêu chí xác thực
     */
    public Candidate processResume(String resumeText) {
        log.info("[ETL] Bắt đầu xử lý CV, độ dài: {} ký tự", resumeText.length());

        // --- Bước 1: EXTRACT - dựng prompt ---
        PromptTemplate promptTemplate = new PromptTemplate(PROMPT_TEMPLATE);
        String renderedPrompt = promptTemplate.render(
                Map.of("resume", resumeText, "format", converter.getFormat())
        );
        log.debug("[ETL][Extract] Prompt đã dựng:\n{}", renderedPrompt);

        // --- Bước 2: TRANSFORM - gọi mô hình ngôn ngữ ---
        log.info("[ETL][Transform] Gửi yêu cầu tới mô hình ngôn ngữ...");
        String rawJson = chatModel
                .call(new Prompt(renderedPrompt))
                .getResult()
                .getOutput()
                .getText();
        log.info("[ETL][Transform] Nhận phản hồi JSON:\n{}", rawJson);

        // --- Bước 3: TRANSFORM - chuyển JSON thành record ---
        CandidateExtraction extraction = converter.convert(rawJson);
        log.info("[ETL][Transform] Bóc tách thành công: {}", extraction);

        // --- Bước 4: VALIDATE ---
        validate(extraction);

        // --- Bước 5: LOAD - lưu cơ sở dữ liệu (transaction ngắn tách biệt) ---
        return saveCandidate(extraction);
    }

    /**
     * Xác thực ba điều kiện tối thiểu trước khi cho phép ghi dữ liệu.
     * Mỗi phép kiểm độc lập và ném IllegalArgumentException kèm thông báo rõ ràng.
     */
    private void validate(CandidateExtraction extraction) {

        // Kiểm 1: họ tên không được null hoặc rỗng
        if (extraction.fullName() == null || extraction.fullName().isBlank()) {
            throw new IllegalArgumentException(
                    "[ETL][Validate] CV bị từ chối: không tìm thấy họ tên ứng viên.");
        }

        // Kiểm 2: email phải tồn tại và khớp định dạng chuẩn
        if (extraction.email() == null
                || !extraction.email().matches(
                        "^[A-Za-z0-9+_.-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}$")) {
            throw new IllegalArgumentException(
                    "[ETL][Validate] CV bị từ chối: email không hợp lệ hoặc bị thiếu - "
                            + extraction.email());
        }

        // Kiểm 3: số năm kinh nghiệm không được null và không được âm
        if (extraction.yearsExperience() == null || extraction.yearsExperience() < 0) {
            throw new IllegalArgumentException(
                    "[ETL][Validate] CV bị từ chối: số năm kinh nghiệm không hợp lệ - "
                            + extraction.yearsExperience());
        }

        // Kiểm thêm: phát hiện email trùng trước khi mở transaction ghi,
        // tránh lãng phí giao dịch cơ sở dữ liệu chỉ để bị rollback vì vi phạm unique
        if (candidateRepository.existsByEmail(extraction.email())) {
            throw new IllegalArgumentException(
                    "[ETL][Validate] CV bị từ chối: hồ sơ với email "
                            + extraction.email() + " đã tồn tại trong hệ thống.");
        }

        log.info("[ETL][Validate] Hồ sơ hợp lệ, tiến hành lưu.");
    }

    /**
     * Ánh xạ record thành thực thể và lưu cơ sở dữ liệu trong một transaction ngắn.
     *
     * Gọi LLM nằm NGOÀI ranh giới transaction một cách có chủ đích: transaction
     * chỉ mở đúng lúc cần ghi và đóng ngay sau khi ghi xong, không chiếm giữ
     * connection pool trong khoảng thời gian chờ mạng của bước gọi LLM.
     * Phân tích trade-off đầy đủ xem ở mục 3 của tài liệu thiết kế.
     *
     * Lưu ý kỹ thuật: @Transactional trên phương thức nội bộ của cùng một lớp
     * không kích hoạt vì lời gọi nội bộ không đi qua proxy của Spring AOP.
     * Trong môi trường sản xuất cần tách thành một lớp persistence riêng
     * (ví dụ CandidatePersistencePort) hoặc dùng TransactionTemplate trực tiếp
     * để kiểm soát transaction theo cách lập trình và đảm bảo proxy được gọi đúng.
     */
    @Transactional
    public Candidate saveCandidate(CandidateExtraction extraction) {
        Candidate candidate = Candidate.from(extraction);
        Candidate saved     = candidateRepository.save(candidate);
        log.info("[ETL][Load] Đã lưu ứng viên id={}, email={}", saved.getId(), saved.getEmail());
        return saved;
    }
}
