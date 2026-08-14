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
        this.fullName       = fullName;
        this.phone          = phone;
        this.email          = email;
        this.skills         = skills;
        this.yearsExperience = yearsExperience;
    }

    /**
     * Factory method: ánh xạ từ record bóc tách sang thực thể có thể lưu được.
     * Tách logic ánh xạ vào đây để service không cần biết về constructor nội bộ của entity.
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

    // --- Getters ---

    public Long getId()                { return id; }
    public String getFullName()        { return fullName; }
    public String getPhone()           { return phone; }
    public String getEmail()           { return email; }
    public List<String> getSkills()    { return skills; }
    public Integer getYearsExperience(){ return yearsExperience; }
}
