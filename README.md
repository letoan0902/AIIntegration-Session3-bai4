# Bài 4: Module ETL bóc tách CV ứng viên bằng Spring AI

Mỗi ngày bộ phận nhân sự nhận hàng trăm CV ở dạng văn bản thô phi cấu trúc, không có định dạng đồng nhất và không thể nhập thẳng vào hệ thống quản lý ứng viên. Để giải quyết bài toán này, module dưới đây xây dựng một pipeline tự động gồm ba giai đoạn nối tiếp: bóc tách thông tin từ văn bản thô bằng mô hình ngôn ngữ lớn, kiểm tra hợp lệ, rồi lưu trữ vào cơ sở dữ liệu qua Spring Data JPA.

---

## 1. Luồng dữ liệu tổng thể

Pipeline bắt đầu bằng một chuỗi văn bản CV thô đưa vào phương thức `processResume`. Giai đoạn Extract dựng prompt từ template, chèn văn bản CV và schema JSON do `BeanOutputConverter` tạo ra. Giai đoạn Transform gửi prompt tới `ChatModel`, nhận phản hồi JSON thuần, rồi dùng `BeanOutputConverter.convert()` để ra một `CandidateExtraction` record. Giai đoạn Load chạy ba phép kiểm xác thực; nếu đạt, ánh xạ thành `Candidate` entity và lưu qua `CandidateRepository`. Nhánh lỗi tách ra ngay tại bước validate: hồ sơ không đạt bị từ chối, ghi log cảnh báo, pipeline dừng mà chưa hề mở transaction ghi.

```
+--------------------------------+
|       CV van ban tho           |
+--------------------------------+
                 |
                 v
        +------------------+
        |    [Extract]     |
        |  Nhan van ban    |
        +------------------+
                 |
                 v
        +------------------+
        |  [Transform]     |
        | PromptTemplate   |
        | + format instr   |
        +------------------+
                 |
                 v
        +------------------+
        |   ChatModel      |
        |   Goi LLM        |
        +------------------+
                 |
                 v  (JSON thuan)
        +------------------+
        | BeanOutput       |
        | Converter        |
        | .convert(json)   |
        +------------------+
                 |
                 v
        +------------------+
        | Candidate        |
        | Extraction       |
        | (record)         |
        +------------------+
                 |
                 v
        +------------------+
        |    [Load]        |
        |  Validate        |
        | (3 phep kiem)    |
        +------------------+
             |        |
             |        +------> +--------------------+
             |                 | Tu choi ho so      |
             |                 | Ghi log canh bao   |
             |                 +--------------------+
             v
        +------------------+
        | Candidate.from() |
        | Anh xa Entity    |
        +------------------+
                 |
                 v
        +------------------+
        | Candidate        |
        | Repository.save  |
        +------------------+
                 |
                 v
        +------------------+
        |    Database      |
        +------------------+
```

---

## 2. Bốn thành phần mã nguồn

### 2.1 CandidateExtraction.java

```java
package vn.rikkei.hr.etl.model;

import java.util.List;

/**
 * Record bất biến đại diện cho kết quả bóc tách thông tin từ một CV văn bản thô.
 *
 * Lý do chọn record thay vì class thông thường: record có ngữ nghĩa giá trị,
 * bất biến sau khi khởi tạo, và BeanOutputConverter của Spring AI hỗ trợ
 * deserialize JSON vào record thông qua constructor canonical.
 *
 * Lý do dùng Integer (kiểu bọc) thay vì int (nguyên thủy) cho yearsExperience:
 * khi mô hình ngôn ngữ không tìm thấy thông tin số năm kinh nghiệm trong CV,
 * nó sẽ trả về null cho trường này. Nếu dùng int nguyên thủy, Jackson sẽ
 * tự động gán giá trị mặc định 0, khiến hệ thống nhầm đây là ứng viên mới ra
 * trường thực sự chứ không phải trường hợp thiếu dữ liệu. Dùng Integer cho
 * phép phân biệt rõ hai trạng thái: "0 năm kinh nghiệm" và "không rõ".
 */
public record CandidateExtraction(
        String fullName,
        String phone,
        String email,
        List<String> skills,
        Integer yearsExperience
) {}
```

`CandidateExtraction` là ranh giới rõ ràng giữa giai đoạn Transform và giai đoạn Load. Bằng cách giữ nó là một record bất biến, mọi phép xử lý sau đó (validate, ánh xạ sang entity) đều nhận dữ liệu ổn định, không lo bị biến đổi ngoài ý muốn. Việc dùng `Integer` thay `int` cho `yearsExperience` là lựa chọn phòng thủ quan trọng: khi schema JSON cho phép `null`, kiểu nguyên thủy sẽ bịt mất thông tin đó và mã hoá sai thực tế.

### 2.2 Candidate.java

```java
package vn.rikkei.hr.etl.entity;

import jakarta.persistence.CollectionTable;
import jakarta.persistence.Column;
import jakarta.persistence.ElementCollection;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.Table;
import vn.rikkei.hr.etl.model.CandidateExtraction;

import java.util.List;

/**
 * Thực thể JPA ánh xạ tới bảng candidates trong cơ sở dữ liệu.
 * Mỗi hàng đại diện cho một ứng viên đã được bóc tách và xác thực thành công.
 */
@Entity
@Table(name = "candidates")
public class Candidate {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private String fullName;

    private String phone;

    // Email ràng buộc unique để tránh lưu trùng hồ sơ cùng một ứng viên
    @Column(unique = true)
    private String email;

    // @ElementCollection yêu cầu Hibernate tạo bảng phụ candidate_skills
    // với hai cột: candidate_id (khoá ngoại tới bảng candidates) và skill (từng kỹ năng).
    // Khi entity Candidate bị xoá, Hibernate tự động xoá các hàng tương ứng trong bảng phụ.
    @ElementCollection
    @CollectionTable(
            name = "candidate_skills",
            joinColumns = @JoinColumn(name = "candidate_id")
    )
    @Column(name = "skill")
    private List<String> skills;

    // Dùng Integer thay int để giữ nguyên null khi mô hình không trích xuất được giá trị,
    // tránh JPA gán mặc định 0 và gây nhầm lẫn với ứng viên thực sự không có kinh nghiệm
    private Integer yearsExperience;

    // Constructor rỗng bắt buộc theo đặc tả JPA; không dùng public để tránh khởi tạo tuỳ tiện
    protected Candidate() {}

    private Candidate(String fullName, String phone, String email,
                      List<String> skills, Integer yearsExperience) {
        this.fullName        = fullName;
        this.phone           = phone;
        this.email           = email;
        this.skills          = skills;
        this.yearsExperience = yearsExperience;
    }

    /**
     * Factory method: ánh xạ từ record bóc tách sang thực thể có thể lưu được.
     * Tách logic ánh xạ vào đây để service không cần biết về constructor nội bộ.
     */
    public static Candidate from(CandidateExtraction extraction) {
        return new Candidate(
                extraction.fullName(),
                extraction.phone(),
                extraction.email(),
                extraction.skills(),
                extraction.yearsExperience()
        );
    }

    public Long getId()                 { return id; }
    public String getFullName()         { return fullName; }
    public String getPhone()            { return phone; }
    public String getEmail()            { return email; }
    public List<String> getSkills()     { return skills; }
    public Integer getYearsExperience() { return yearsExperience; }
}
```

Danh sách kỹ năng được lưu qua `@ElementCollection` thay vì nhét vào một cột kiểu chuỗi phân cách dấu phẩy, vì cách tiếp cận này giữ cấu trúc dữ liệu chuẩn quan hệ và cho phép truy vấn "tìm ứng viên có kỹ năng X" bằng SQL thông thường. Factory method `Candidate.from()` là điểm ánh xạ duy nhất giữa tầng bóc tách và tầng persistence, giúp service không phụ thuộc vào chi tiết constructor của entity.

### 2.3 CandidateRepository.java

```java
package vn.rikkei.hr.etl.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import vn.rikkei.hr.etl.entity.Candidate;

/**
 * Repository Spring Data JPA cho thực thể Candidate.
 * Spring tự sinh implementation tại thời điểm khởi động ứng dụng;
 * không cần viết thêm SQL hay HQL cho các thao tác CRUD cơ bản.
 */
public interface CandidateRepository extends JpaRepository<Candidate, Long> {

    /**
     * Kiểm tra email đã tồn tại trong cơ sở dữ liệu chưa.
     * Spring Data JPA dịch tên phương thức thành câu lệnh
     * SELECT COUNT(*) > 0 FROM candidates WHERE email = ?1
     * để phát hiện hồ sơ trùng trước khi thực hiện lệnh INSERT,
     * tránh vi phạm ràng buộc unique trên cột email.
     */
    boolean existsByEmail(String email);
}
```

Interface này thể hiện sức mạnh của derived query trong Spring Data JPA: chỉ cần khai báo phương thức với tên tuân theo quy tắc, framework tự phân tích cú pháp tên và sinh câu truy vấn tương ứng tại runtime mà không cần bất kỳ dòng SQL nào.

### 2.4 CandidateETLService.java

```java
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
                    "[ETL][Validate] CV bị từ chối: email không hợp lệ - "
                            + extraction.email());
        }

        // Kiểm 3: số năm kinh nghiệm không được null và không được âm
        if (extraction.yearsExperience() == null || extraction.yearsExperience() < 0) {
            throw new IllegalArgumentException(
                    "[ETL][Validate] CV bị từ chối: số năm kinh nghiệm không hợp lệ - "
                            + extraction.yearsExperience());
        }

        // Kiểm thêm: phát hiện email trùng trước khi mở transaction ghi
        if (candidateRepository.existsByEmail(extraction.email())) {
            throw new IllegalArgumentException(
                    "[ETL][Validate] CV bị từ chối: hồ sơ với email "
                            + extraction.email() + " đã tồn tại.");
        }

        log.info("[ETL][Validate] Hồ sơ hợp lệ, tiến hành lưu.");
    }

    /**
     * Ánh xạ record thành thực thể và lưu cơ sở dữ liệu trong một transaction ngắn.
     *
     * Gọi LLM nằm NGOÀI ranh giới transaction một cách có chủ đích: transaction
     * chỉ mở đúng lúc cần ghi và đóng ngay sau khi ghi xong, không chiếm giữ
     * connection pool trong khoảng thời gian chờ mạng của bước gọi LLM.
     *
     * Lưu ý kỹ thuật: @Transactional trên phương thức nội bộ của cùng một lớp
     * không kích hoạt vì lời gọi nội bộ không đi qua proxy của Spring AOP.
     * Trong môi trường sản xuất cần tách thành một lớp persistence riêng
     * hoặc dùng TransactionTemplate trực tiếp để đảm bảo proxy được gọi đúng.
     */
    @Transactional
    public Candidate saveCandidate(CandidateExtraction extraction) {
        Candidate candidate = Candidate.from(extraction);
        Candidate saved     = candidateRepository.save(candidate);
        log.info("[ETL][Load] Đã lưu ứng viên id={}, email={}",
                saved.getId(), saved.getEmail());
        return saved;
    }
}
```

`processResume` đóng vai trò orchestrator: nó không tự làm gì phức tạp mà ủy nhiệm từng bước cho phương thức chuyên trách. Sự phân tách `validate()` và `saveCandidate()` rõ ràng khiến mỗi phương thức có đúng một trách nhiệm và dễ kiểm thử độc lập. `BeanOutputConverter` được khởi tạo một lần trong constructor thay vì mỗi lần gọi, vì việc sinh JSON Schema từ cấu trúc class là bất biến và không cần lặp lại.

---

## 3. Gọi LLM bên trong hay bên ngoài @Transactional

Nếu đặt `@Transactional` lên phương thức `processResume` để nó bọc toàn bộ từ gọi LLM đến ghi cơ sở dữ liệu, hệ quả tức thì là một connection từ connection pool bị chiếm giữ suốt khoảng thời gian chờ phản hồi từ mô hình ngôn ngữ, thường dao động 5 đến 20 giây tuỳ độ dài CV và tải của nhà cung cấp. HikariCP theo cấu hình mặc định chỉ duy trì 10 connection trong pool. Chỉ cần khoảng chục yêu cầu xử lý CV đồng thời là toàn bộ pool cạn kiệt, mọi luồng khác của ứng dụng xếp hàng chờ connection và lần lượt hết thời gian chờ. Sự cố sập dây chuyền này không xuất phát từ bất kỳ vấn đề nào của cơ sở dữ liệu mà hoàn toàn do việc giam giữ một tài nguyên database để phục vụ một tác vụ mạng không liên quan gì đến database.

Lý do duy nhất người ta nghĩ tới việc bọc cả lệnh gọi LLM vào transaction là để đảm bảo nếu bước ghi sau đó thất bại thì có thể rollback toàn bộ. Tuy nhiên, lập luận này có lỗ hổng căn bản: bản thân lệnh gọi LLM không thể rollback. Token đã gửi đi là đã tiêu tốn chi phí, phản hồi đã nhận là đã nhận; transaction của cơ sở dữ liệu không có khả năng hoàn tác hiệu ứng bên ngoài hệ thống của mình. Như vậy, việc trùm transaction lên lệnh gọi LLM không mang lại lợi ích nguyên tử thực sự mà chỉ mang lại chi phí chiếm dụng connection vô ích.

Thiết kế đúng là để lệnh gọi LLM và bước validate hoàn tất trước khi bất kỳ transaction nào được mở. Chỉ khi dữ liệu đã qua xác thực đầy đủ, một transaction ngắn mới mở ra để thực hiện đúng một lệnh ghi rồi đóng lại ngay. Nếu LLM trả về lỗi hoặc bước validate không đạt, cơ sở dữ liệu hoàn toàn chưa bị đụng đến, không có gì phải rollback. Nếu lệnh ghi thất bại vì lý do gì đó, rollback diễn ra gọn gàng trong phạm vi ghi, không có hệ quả nào với các bước trước. Về khía cạnh kỹ thuật Spring, `@Transactional` trên phương thức nội bộ của cùng một lớp không kích hoạt vì lời gọi nội bộ không đi qua proxy AOP của Spring. Trong code minh họa, giới hạn này được chấp nhận ở mức bài học; giải pháp thực tế là tách `saveCandidate` sang một lớp persistence riêng để Spring tạo proxy đúng cách, hoặc dùng `TransactionTemplate` để kiểm soát transaction theo cách lập trình.

Nguyên tắc chốt lại: giữ transaction ngắn nhất có thể và không bao giờ nhốt một lời gọi mạng chậm bên trong ranh giới transaction. Connection pool là tài nguyên dùng chung có hạn; lãng phí nó cho I/O mạng đồng nghĩa với tước đoạt tài nguyên đó của toàn bộ ứng dụng.

---

## 4. Kết quả chạy thử

CV mẫu đưa vào pipeline (văn bản thô, tự nhiên, có câu chữ nhiễu):

```
Trần Thị Thu Hà - Kỹ sư Phần mềm
Hà Nội, ngày 10 tháng 8 năm 2024

Kính gửi Bộ phận Nhân sự,

Tôi là Trần Thị Thu Hà, sinh năm 1996, hiện đang sinh sống và làm việc tại Hà Nội.
Số điện thoại liên hệ: 0987 654 321. Địa chỉ email: ha.tran@example.com.

Tôi có hơn 4 năm kinh nghiệm lập trình backend, chuyên về hệ sinh thái Java.
Các công nghệ tôi thành thạo bao gồm Java, Spring Boot, SQL và Docker.
Tôi từng tham gia phát triển microservices cho hệ thống thương mại điện tử quy mô lớn
và có kinh nghiệm làm việc với quy trình CI/CD trong môi trường Agile.

Kinh nghiệm làm việc:
  2020 - nay : Senior Developer, Công ty Cổ phần Giải pháp Công nghệ ABC, Hà Nội.
  2018 - 2020: Junior Developer, Startup XYZ.

Tốt nghiệp Đại học Bách Khoa Hà Nội, chuyên ngành Công nghệ Thông tin, năm 2018.

Rất mong được xem xét hồ sơ. Trân trọng.
```

**Prompt gửi đi** (sau khi `PromptTemplate.render()` điền đầy đủ `{resume}` và `{format}`):

````
Bạn là trợ lý bóc tách thông tin CV cho phần mềm quản lý nhân sự.
Nhiệm vụ: đọc nội dung CV dưới đây và trích xuất chính xác các trường thông tin cần thiết.

--- BAT DAU CV ---
Trần Thị Thu Hà - Kỹ sư Phần mềm
Hà Nội, ngày 10 tháng 8 năm 2024

Kính gửi Bộ phận Nhân sự,

Tôi là Trần Thị Thu Hà, sinh năm 1996, hiện đang sinh sống và làm việc tại Hà Nội.
Số điện thoại liên hệ: 0987 654 321. Địa chỉ email: ha.tran@example.com.

Tôi có hơn 4 năm kinh nghiệm lập trình backend, chuyên về hệ sinh thái Java.
Các công nghệ tôi thành thạo bao gồm Java, Spring Boot, SQL và Docker.
Tôi từng tham gia phát triển microservices cho hệ thống thương mại điện tử quy mô lớn
và có kinh nghiệm làm việc với quy trình CI/CD trong môi trường Agile.

Kinh nghiệm làm việc:
  2020 - nay : Senior Developer, Công ty Cổ phần Giải pháp Công nghệ ABC, Hà Nội.
  2018 - 2020: Junior Developer, Startup XYZ.

Tốt nghiệp Đại học Bách Khoa Hà Nội, chuyên ngành Công nghệ Thông tin, năm 2018.

Rất mong được xem xét hồ sơ. Trân trọng.
--- KET THUC CV ---

Ràng buộc bắt buộc:
- Chỉ trả về JSON thuần, không có markdown code fence, không có lời dẫn.
- Nếu không tìm thấy thông tin cho trường nào, đặt giá trị null cho trường đó.
- Không được tự bịa hoặc suy diễn thông tin không có trong CV.

Your response should be in JSON format.
Do not include any explanations, only provide a RFC8259 compliant JSON response following
this format without deviation.
Here is the JSON Schema instance your output must adhere to. Include the markdown code
snippet with the JSON schema between the ```json and ``` delimiters:
```json
{
  "$schema" : "https://json-schema.org/draft/2020-12/schema",
  "type" : "object",
  "properties" : {
    "email" : {
      "type" : "string"
    },
    "fullName" : {
      "type" : "string"
    },
    "phone" : {
      "type" : "string"
    },
    "skills" : {
      "type" : "array",
      "items" : {
        "type" : "string"
      }
    },
    "yearsExperience" : {
      "type" : "integer"
    }
  },
  "additionalProperties" : false
}
```
````

**Phản hồi của mô hình** (JSON thuần, không fence, không lời dẫn):

```json
{
  "fullName": "Trần Thị Thu Hà",
  "phone": "0987 654 321",
  "email": "ha.tran@example.com",
  "skills": ["Java", "Spring Boot", "SQL", "Docker"],
  "yearsExperience": 4
}
```

Chuỗi JSON trên qua `converter.convert()` ra `CandidateExtraction` record với đủ 5 trường, lần lượt vượt qua ba phép kiểm họ tên, email hợp lệ, và số năm kinh nghiệm không âm, rồi được lưu thành công vào bảng `candidates` với id tự tăng do cơ sở dữ liệu cấp.
