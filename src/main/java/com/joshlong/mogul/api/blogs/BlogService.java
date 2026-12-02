package com.joshlong.mogul.api.blogs;

import com.joshlong.mogul.api.NewestFirst;
import com.joshlong.mogul.api.compositions.Composition;
import com.joshlong.mogul.api.managedfiles.ManagedFile;

import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Map;

public interface BlogService {

	Collection<Blog> getAllBlogsByMogul(Long mogulId);

	Collection<Blog> getBlogsFor(long mogulId);

	Collection<Post> getPostsForBlog(long blogId);

	Collection<Post> getVisiblePostsForBlog(long blogId);

	/**
	 * a page of the blog's posts, newest first, with the one extra row that tells
	 * {@link NewestFirst#connection} there's another page
	 */
	List<Post> getNewestPostsForBlog(long blogId, NewestFirst page);

	/** how many posts the blog has */
	int countPostsForBlog(long blogId);

	void deletePost(Long postId);

	void setPostVisibility(Long postId, boolean visible);

	Blog createBlog(Long mogulId, String title, String description);

	Blog updateBlog(Long mogulId, Long blogId, String title, String description, String rssUrl);

	Blog getBlogById(Long id);

	Post getPostById(Long id);

	Map<Long, Post> getPostsByIds(Collection<Long> ids);

	void deleteBlog(Long id);

	String summarize(String content);

	/**
	 * summarizes the content in the language given as a BCP 47 tag. a null language
	 * leaves the model's default in place.
	 */
	String summarize(String content, String language);

	Post updatePost(Long postId, Date publishedAt, String title, String content, String summary, String rssSlug);

	Post createPost(Long blogId, Date published, String title, String content, String summary);

	Post createPost(Long blogId, Date published, String title, String content, String summary, String rssSlug);

	Collection<Post> findPostsByTitle(Long blogId, String title);

	/**
	 * I imagine a world whereas you type text and reference images that we resolve all
	 * URLs and download them, making them available in the ManagedFile file system as
	 * public ManagedFiles. You could also choose to add an image and then reference it by
	 * its id or a key or something. we'll discover it and automatically replace it with
	 * the actual source.
	 */
	Map<String, ManagedFile> resolveAssetsForPost(Long postId);

	Composition getBlogPostDescriptionComposition(Long postId);

}
